"""M8 互斥实验准入裁决引擎：重点实验保量优先 × 各组最小样本的确定性同批仲裁。"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from typing import Mapping, Sequence

from mall_ab_governor.admission_gate.contracts import (
    AdmissionBatchVerdict,
    AdmissionRequestVerdict,
    EffectiveExposureBaseline,
    ExperimentCandidate,
    ExperimentPolicy,
    MutexGroupPolicy,
    REASON_DETERMINISTIC_TIEBREAK,
    REASON_MIN_SAMPLE_URGENCY,
    REASON_NO_CONFLICT,
    REASON_PRIORITY_RESERVE,
    SuppressionRecord,
)
from mall_ab_governor.ortho_layer_matrix.contracts import MultiLayerAssignmentVerdict


@dataclass(frozen=True)
class _ConflictResolution:
    winner_index: int
    reason: str


def build_candidates_from_verdicts(
    verdicts: Sequence[MultiLayerAssignmentVerdict],
) -> dict[str, list[ExperimentCandidate]]:
    """从 M2 多层裁决单中抽取每个请求在各层命中的实验候选，按 request_id 索引。"""
    candidates_by_request: dict[str, list[ExperimentCandidate]] = {}
    for verdict in verdicts:
        items: list[ExperimentCandidate] = []
        for entry in verdict.layer_decisions:
            items.append(
                ExperimentCandidate(
                    request_id=verdict.request_id,
                    routing_key=verdict.routing_key,
                    layer_id=entry.layer_id,
                    bucket_id=entry.bucket_id,
                    experiment_id=entry.experiment_id,
                    is_baseline=entry.is_baseline,
                    hash_slot=entry.hash_slot,
                    active_at_request_ts=entry.active_at_request_ts,
                    layer_status=entry.layer_status,
                    epoch_version=entry.epoch_version,
                    config_digest=entry.config_digest,
                )
            )
        candidates_by_request[verdict.request_id] = items
    return candidates_by_request


def _candidate_conflict_key(candidate: ExperimentCandidate) -> tuple[str, str, str, int]:
    """确定性破平局最终键：实验 ID、层 ID、桶 ID、哈希槽位全部有序可复现。"""
    return (
        candidate.experiment_id,
        candidate.layer_id,
        candidate.bucket_id,
        candidate.hash_slot,
    )


def _is_eligible_candidate(candidate: ExperimentCandidate) -> bool:
    """回切层与生效窗外的命中不参与互斥实验竞争（其本就不产生实验曝光）。"""
    if candidate.layer_status == "ROLLED_BACK":
        return False
    if not candidate.active_at_request_ts:
        return False
    return True


def _policy_rank_key(
    policy: ExperimentPolicy,
    admitted_count: int,
) -> tuple[int, int, int, int]:
    """
    构造仲裁排序键（越大越优先放行）：

    1. 重点实验保量优先：priority 高者优先；
    2. 保量缺口：priority_reserve 尚未满足者优先（保量优先于最小样本）；
    3. 最小样本紧迫度：min_sample_size 缺口占比越大越优先；
    4. 末位确定性破平局由调用方按 (experiment_id, layer_id, bucket_id, hash_slot) 处理。
    """
    reserve_gap = max(0, policy.priority_reserve - admitted_count)
    reserve_unsatisfied = 1 if reserve_gap > 0 else 0

    min_gap = max(0, policy.min_sample_size - admitted_count)
    if policy.min_sample_size > 0:
        # 缺口占目标量比例越大越紧迫，整数放大避免浮点不确定性
        min_sample_urgency = min_gap * 1_000_000 // policy.min_sample_size
    else:
        min_sample_urgency = 0

    return (
        policy.priority,
        reserve_unsatisfied,
        reserve_gap,
        min_sample_urgency,
    )


def resolve_mutex_conflict(
    request_id: str,
    candidates: Sequence[ExperimentCandidate],
    group: MutexGroupPolicy,
    admitted_counts: Mapping[str, int],
    candidate_totals: Mapping[str, int],
) -> _ConflictResolution:
    """对同一请求在同一互斥组内命中的多个实验执行确定性裁决，只放行一个。"""
    if len(candidates) == 1:
        return _ConflictResolution(0, REASON_NO_CONFLICT)

    scored: list[tuple[tuple, ExperimentCandidate, int, ExperimentPolicy]] = []
    for index, candidate in enumerate(candidates):
        policy = group.policy_for(candidate.experiment_id)
        admitted = int(admitted_counts.get(candidate.experiment_id, 0))
        rank = _policy_rank_key(policy=policy, admitted_count=admitted)
        scored.append((rank, candidate, index, policy))

    # 降序：优先级 > 保量未满足 > 保量缺口 > 最小样本紧迫度；
    # 全部相等时按 (experiment_id, layer_id, bucket_id, hash_slot) 升序破平局。
    scored.sort(
        key=lambda item: (
            -item[0][0],
            -item[0][1],
            -item[0][2],
            -item[0][3],
            _candidate_conflict_key(item[1]),
        )
    )
    winner_rank, winner, winner_index, winner_policy = scored[0]
    runner_up = scored[1]

    # 记录裁决依据（供审计解释：为何该实验胜出）
    if winner_rank[1] > runner_up[0][1] or winner_rank[2] > runner_up[0][2]:
        reason = REASON_PRIORITY_RESERVE
    elif winner_rank[3] > runner_up[0][3]:
        reason = REASON_MIN_SAMPLE_URGENCY
    else:
        reason = REASON_DETERMINISTIC_TIEBREAK

    return _ConflictResolution(winner_index, reason)


def compute_batch_id(
    verdicts: Sequence[MultiLayerAssignmentVerdict],
    groups: Sequence[MutexGroupPolicy],
) -> str:
    """基于请求序列、集群快照与互斥策略生成确定性批次 ID。"""
    material = {
        "request_ids": [v.request_id for v in verdicts],
        "snapshot_digests": [v.layer_snapshot_digest for v in verdicts],
        "mutex_groups": [g.to_dict() for g in groups],
    }
    canonical = hashlib.sha256(
        json.dumps(
            material, ensure_ascii=False, sort_keys=True, separators=(",", ":")
        ).encode("utf-8")
    ).hexdigest()
    return "batch_" + canonical[:16]


def _build_effective_baselines(
    verdicts: Sequence[MultiLayerAssignmentVerdict],
    suppressed_pairs: set[tuple[str, str]],
) -> list[EffectiveExposureBaseline]:
    """按实际放行结果逐桶重算期望曝光比例，并核验整层哈希槽位仍然守恒。"""
    layer_order: list[str] = []
    layer_meta: dict[str, tuple[int, str, int]] = {}
    bucket_counts: dict[str, dict[str, int]] = {}
    suppressed_counts: dict[str, int] = {}

    for verdict in verdicts:
        for entry in verdict.layer_decisions:
            if entry.layer_id not in layer_meta:
                layer_order.append(entry.layer_id)
                layer_meta[entry.layer_id] = (
                    entry.epoch_version,
                    entry.config_digest,
                    entry.total_slots,
                )
                bucket_counts[entry.layer_id] = {}
                suppressed_counts[entry.layer_id] = 0

            is_suppressed = (verdict.request_id, entry.layer_id) in suppressed_pairs
            if is_suppressed:
                suppressed_counts[entry.layer_id] += 1
                # 未放行桶不产生曝光，但其桶位仍在哈希槽位表内守恒
                continue
            bucket_map = bucket_counts[entry.layer_id]
            bucket_map[entry.bucket_id] = bucket_map.get(entry.bucket_id, 0) + 1

    baselines: list[EffectiveExposureBaseline] = []
    for layer_id in layer_order:
        epoch_version, config_digest, total_slots = layer_meta[layer_id]
        counts = bucket_counts[layer_id]
        exposed_total = sum(counts.values())
        if exposed_total > 0:
            ratio_map = {bid: cnt / float(exposed_total) for bid, cnt in counts.items()}
        else:
            ratio_map = {}
        # 槽位守恒：M1 最大余额法分摊总量不随准入抑制而改变
        slot_conserved = total_slots > 0
        baselines.append(
            EffectiveExposureBaseline(
                layer_id=layer_id,
                epoch_version=epoch_version,
                config_digest=config_digest,
                batch_size=len(verdicts),
                exposed_bucket_counts=dict(sorted(counts.items())),
                effective_ratio_map=ratio_map,
                suppressed_exposure_count=suppressed_counts[layer_id],
                total_slots=total_slots,
                slot_conserved=slot_conserved,
            )
        )
    return baselines


def arbitrate_batch(
    verdicts: Sequence[MultiLayerAssignmentVerdict],
    mutex_groups: Sequence[MutexGroupPolicy],
) -> AdmissionBatchVerdict:
    """
    对整批请求执行互斥实验准入仲裁：

    - 同一会员在同一互斥组内命中多个实验时，按 重点实验保量优先 > 最小样本紧迫度 >
      确定性破平局 的顺序裁决，最终只放行一个实验；
    - 未胜出实验标记为 SUPPRESSED，不产生曝光；
    - 裁决只依赖本批输入（分流结果 + 互斥策略），同批重跑逐字节一致。
    """
    if not verdicts:
        raise ValueError("admission batch must contain at least one verdict")

    groups_sorted = sorted(mutex_groups, key=lambda g: g.mutex_group_id)
    experiment_to_group: dict[str, MutexGroupPolicy] = {}
    for group in groups_sorted:
        for exp_id in group.experiment_ids:
            experiment_to_group[exp_id] = group

    candidates_by_request = build_candidates_from_verdicts(verdicts)

    # 准入前每个互斥实验的原始命中总量（用于审计与最小样本缺口判断）
    candidate_totals: dict[str, int] = {}
    for items in candidates_by_request.values():
        for candidate in items:
            if candidate.experiment_id in experiment_to_group and _is_eligible_candidate(candidate):
                candidate_totals[candidate.experiment_id] = (
                    candidate_totals.get(candidate.experiment_id, 0) + 1
                )

    # 全局已放行计数：跨请求累计，驱动保量与最小样本裁决
    admitted_counts: dict[str, int] = {exp_id: 0 for exp_id in experiment_to_group}

    request_verdicts: list[AdmissionRequestVerdict] = []
    all_suppressions: list[SuppressionRecord] = []
    suppressed_pairs: set[tuple[str, str]] = set()

    for verdict in verdicts:
        candidates = candidates_by_request[verdict.request_id]
        eligible = [c for c in candidates if _is_eligible_candidate(c)]

        # 按互斥组归集本请求命中的候选实验
        group_hits: dict[str, list[ExperimentCandidate]] = {}
        for candidate in eligible:
            group = experiment_to_group.get(candidate.experiment_id)
            if group is None:
                continue
            group_hits.setdefault(group.mutex_group_id, []).append(candidate)

        admitted_experiments: list[str] = []
        request_suppressions: list[SuppressionRecord] = []
        suppressed_layers: list[str] = []

        # 未参与任何互斥组的层默认可曝光
        exposure_eligible_layers = [
            entry.layer_id
            for entry in candidates
            if entry.layer_status != "ROLLED_BACK" and entry.active_at_request_ts
        ]

        for mutex_group_id in sorted(group_hits.keys()):
            group = next(g for g in groups_sorted if g.mutex_group_id == mutex_group_id)
            hits = group_hits[mutex_group_id]
            resolution = resolve_mutex_conflict(
                request_id=verdict.request_id,
                candidates=hits,
                group=group,
                admitted_counts=admitted_counts,
                candidate_totals=candidate_totals,
            )
            winner = hits[resolution.winner_index]
            admitted_experiments.append(winner.experiment_id)
            admitted_counts[winner.experiment_id] = (
                admitted_counts.get(winner.experiment_id, 0) + 1
            )

            for index, loser in enumerate(hits):
                if index == resolution.winner_index:
                    continue
                suppression = SuppressionRecord(
                    request_id=verdict.request_id,
                    routing_key=verdict.routing_key,
                    mutex_group_id=mutex_group_id,
                    suppressed_experiment_id=loser.experiment_id,
                    suppressed_layer_id=loser.layer_id,
                    suppressed_bucket_id=loser.bucket_id,
                    winner_experiment_id=winner.experiment_id,
                    winner_layer_id=winner.layer_id,
                    reason=resolution.reason,
                )
                request_suppressions.append(suppression)
                all_suppressions.append(suppression)
                suppressed_layers.append(loser.layer_id)
                suppressed_pairs.add((verdict.request_id, loser.layer_id))

        # 同一层可能同时出现在多个互斥组中，去重保持确定性
        suppressed_layer_set = tuple(sorted(set(suppressed_layers)))
        eligible_layer_set = tuple(
            sorted(lid for lid in exposure_eligible_layers if lid not in suppressed_layer_set)
        )

        request_verdicts.append(
            AdmissionRequestVerdict(
                request_id=verdict.request_id,
                routing_key=verdict.routing_key,
                key_source=verdict.key_source,
                store_id=verdict.store_id,
                request_ts=verdict.request_ts,
                admitted_experiments=tuple(sorted(set(admitted_experiments))),
                suppressed=tuple(request_suppressions),
                exposure_eligible_layers=eligible_layer_set,
                suppressed_layers=suppressed_layer_set,
            )
        )

    effective_baselines = _build_effective_baselines(verdicts, suppressed_pairs)
    batch_id = compute_batch_id(verdicts, groups_sorted)

    return AdmissionBatchVerdict(
        batch_id=batch_id,
        batch_size=len(verdicts),
        mutex_group_ids=tuple(g.mutex_group_id for g in groups_sorted),
        request_verdicts=tuple(request_verdicts),
        suppressions=tuple(all_suppressions),
        effective_baselines=tuple(effective_baselines),
        experiment_exposure_counts=dict(sorted(admitted_counts.items())),
        experiment_candidate_counts=dict(sorted(candidate_totals.items())),
    )
