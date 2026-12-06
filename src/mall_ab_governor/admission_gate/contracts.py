"""M8 互斥实验准入单、保量/最小样本策略与实际放行基线数据契约。"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


# 准入裁决原因码
REASON_NO_CONFLICT = "NO_MUTEX_CONFLICT"
REASON_PRIORITY_RESERVE = "PRIORITY_EXPERIMENT_RESERVE"
REASON_MIN_SAMPLE_URGENCY = "MIN_SAMPLE_URGENCY"
REASON_DETERMINISTIC_TIEBREAK = "DETERMINISTIC_TIEBREAK"
REASON_GROUP_UNDECLARED = "NO_MUTEX_GROUP"
REASON_ROLLED_BACK = "LAYER_ROLLED_BACK"
REASON_OUTSIDE_WINDOW = "OUTSIDE_ACTIVE_WINDOW"

# 准入状态
STATUS_ADMITTED = "ADMITTED"
STATUS_SUPPRESSED = "SUPPRESSED"


@dataclass(frozen=True)
class ExperimentPolicy:
    """单个实验在互斥准入中的保量优先级与最小样本约束。"""

    experiment_id: str
    priority: int = 0
    priority_reserve: int = 0
    min_sample_size: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "experiment_id": self.experiment_id,
            "priority": self.priority,
            "priority_reserve": self.priority_reserve,
            "min_sample_size": self.min_sample_size,
        }

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "ExperimentPolicy":
        return cls(
            experiment_id=str(raw["experiment_id"]).strip(),
            priority=int(raw.get("priority", 0)),
            priority_reserve=int(raw.get("priority_reserve", 0)),
            min_sample_size=int(raw.get("min_sample_size", 0)),
        )


@dataclass(frozen=True)
class MutexGroupPolicy:
    """跨层互斥实验组声明：同一会员在同一组内最多只能放行一个实验。"""

    mutex_group_id: str
    experiment_ids: tuple[str, ...]
    policies: tuple[ExperimentPolicy, ...]

    def policy_for(self, experiment_id: str) -> ExperimentPolicy:
        for item in self.policies:
            if item.experiment_id == experiment_id:
                return item
        return ExperimentPolicy(experiment_id=experiment_id)

    def to_dict(self) -> dict[str, Any]:
        return {
            "mutex_group_id": self.mutex_group_id,
            "experiment_ids": list(self.experiment_ids),
            "policies": [item.to_dict() for item in self.policies],
        }

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "MutexGroupPolicy":
        experiment_ids = tuple(sorted(str(item).strip() for item in raw.get("experiment_ids", [])))
        policies = tuple(
            sorted(
                (ExperimentPolicy.from_dict(item) for item in raw.get("policies", [])),
                key=lambda item: item.experiment_id,
            )
        )
        return cls(
            mutex_group_id=str(raw["mutex_group_id"]).strip(),
            experiment_ids=experiment_ids,
            policies=policies,
        )


@dataclass(frozen=True)
class ExperimentCandidate:
    """单条请求在某个互斥实验上的命中候选（来自 M2 确定性哈希分流）。"""

    request_id: str
    routing_key: str
    layer_id: str
    bucket_id: str
    experiment_id: str
    is_baseline: bool
    hash_slot: int
    active_at_request_ts: bool
    layer_status: str
    epoch_version: int
    config_digest: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "request_id": self.request_id,
            "routing_key": self.routing_key,
            "layer_id": self.layer_id,
            "bucket_id": self.bucket_id,
            "experiment_id": self.experiment_id,
            "is_baseline": self.is_baseline,
            "hash_slot": self.hash_slot,
            "active_at_request_ts": self.active_at_request_ts,
            "layer_status": self.layer_status,
            "epoch_version": self.epoch_version,
            "config_digest": self.config_digest,
        }


@dataclass(frozen=True)
class SuppressionRecord:
    """未胜出实验的不放行凭证：该实验不得曝光，其后续成交不得计入自身护栏。"""

    request_id: str
    routing_key: str
    mutex_group_id: str
    suppressed_experiment_id: str
    suppressed_layer_id: str
    suppressed_bucket_id: str
    winner_experiment_id: str
    winner_layer_id: str
    reason: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "request_id": self.request_id,
            "routing_key": self.routing_key,
            "mutex_group_id": self.mutex_group_id,
            "suppressed_experiment_id": self.suppressed_experiment_id,
            "suppressed_layer_id": self.suppressed_layer_id,
            "suppressed_bucket_id": self.suppressed_bucket_id,
            "winner_experiment_id": self.winner_experiment_id,
            "winner_layer_id": self.winner_layer_id,
            "reason": self.reason,
        }


@dataclass(frozen=True)
class AdmissionRequestVerdict:
    """单条请求的准入单：每个互斥组至多一个实验放行，其余命中全部抑制。"""

    request_id: str
    routing_key: str
    key_source: str
    store_id: str
    request_ts: int
    admitted_experiments: tuple[str, ...]
    suppressed: tuple[SuppressionRecord, ...]
    # 按 layer_id 给出该请求最终是否允许曝光（未被任何互斥组抑制）
    exposure_eligible_layers: tuple[str, ...]
    suppressed_layers: tuple[str, ...]

    def is_layer_suppressed(self, layer_id: str) -> bool:
        return layer_id in self.suppressed_layers

    def to_dict(self) -> dict[str, Any]:
        return {
            "request_id": self.request_id,
            "routing_key": self.routing_key,
            "key_source": self.key_source,
            "store_id": self.store_id,
            "request_ts": self.request_ts,
            "admitted_experiments": list(self.admitted_experiments),
            "suppressed": [item.to_dict() for item in self.suppressed],
            "exposure_eligible_layers": list(self.exposure_eligible_layers),
            "suppressed_layers": list(self.suppressed_layers),
        }


@dataclass(frozen=True)
class EffectiveExposureBaseline:
    """单层按实际放行重算的期望曝光比例（SRM 偏斜检测的新基准）。"""

    layer_id: str
    epoch_version: int
    config_digest: str
    batch_size: int
    # 每个桶的实际放行曝光计数与对应期望比例（和为 1.0）
    exposed_bucket_counts: dict[str, int]
    effective_ratio_map: dict[str, float]
    suppressed_exposure_count: int
    # 哈希槽位守恒核验：槽位表分摊总量不随准入改变
    total_slots: int
    slot_conserved: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "layer_id": self.layer_id,
            "epoch_version": self.epoch_version,
            "config_digest": self.config_digest,
            "batch_size": self.batch_size,
            "exposed_bucket_counts": dict(sorted(self.exposed_bucket_counts.items())),
            "effective_ratio_map": {
                k: round(v, 10) for k, v in sorted(self.effective_ratio_map.items())
            },
            "suppressed_exposure_count": self.suppressed_exposure_count,
            "total_slots": self.total_slots,
            "slot_conserved": self.slot_conserved,
        }


@dataclass(frozen=True)
class AdmissionBatchVerdict:
    """一批请求的完整准入裁决单集合、抑制凭证与按实际放行重算的期望基线。"""

    batch_id: str
    batch_size: int
    mutex_group_ids: tuple[str, ...]
    request_verdicts: tuple[AdmissionRequestVerdict, ...]
    suppressions: tuple[SuppressionRecord, ...]
    effective_baselines: tuple[EffectiveExposureBaseline, ...]
    # 每个互斥实验在本批中的放行曝光数（供最小样本/保量核验）
    experiment_exposure_counts: dict[str, int]
    # 每个互斥实验在本批中的原始命中数（准入前）
    experiment_candidate_counts: dict[str, int]

    def verdict_for(self, request_id: str) -> AdmissionRequestVerdict | None:
        for item in self.request_verdicts:
            if item.request_id == request_id:
                return item
        return None

    def baseline_for(self, layer_id: str) -> EffectiveExposureBaseline | None:
        for item in self.effective_baselines:
            if item.layer_id == layer_id:
                return item
        return None

    def is_exposure_suppressed(self, request_id: str, layer_id: str) -> bool:
        verdict = self.verdict_for(request_id)
        if verdict is None:
            return False
        return verdict.is_layer_suppressed(layer_id)

    def suppressed_shopper_keys_for_experiment(self, experiment_id: str) -> tuple[str, ...]:
        return tuple(
            sorted(
                {
                    item.routing_key
                    for item in self.suppressions
                    if item.suppressed_experiment_id == experiment_id
                }
            )
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "batch_id": self.batch_id,
            "batch_size": self.batch_size,
            "mutex_group_ids": list(self.mutex_group_ids),
            "request_verdicts": [item.to_dict() for item in self.request_verdicts],
            "suppressions": [item.to_dict() for item in self.suppressions],
            "effective_baselines": [item.to_dict() for item in self.effective_baselines],
            "experiment_exposure_counts": dict(sorted(self.experiment_exposure_counts.items())),
            "experiment_candidate_counts": dict(sorted(self.experiment_candidate_counts.items())),
        }
