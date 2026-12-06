"""M8 互斥实验准入裁决对外服务门面：编排 M2 分流、批量仲裁与护栏曝光过滤。"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Sequence

from mall_ab_governor.admission_gate.admission_engine import arbitrate_batch
from mall_ab_governor.admission_gate.contracts import (
    AdmissionBatchVerdict,
    ExperimentPolicy,
    MutexGroupPolicy,
)
from mall_ab_governor.gmv_guardrail_watch.contracts import GuardrailMetricEvent
from mall_ab_governor.ortho_layer_matrix.contracts import MultiLayerAssignmentVerdict
from mall_ab_governor.ortho_layer_matrix.service import OrthoLayerMatrixService
from mall_ab_governor.shopper_hash_router.contracts import ShopperIdentity


class AdmissionGateService:
    """在 M2 正交分流之上叠加跨层互斥实验准入，保证同批请求每个互斥组只放行一个实验。"""

    def __init__(
        self,
        ortho_matrix: OrthoLayerMatrixService,
        mutex_groups: Sequence[MutexGroupPolicy] | None = None,
    ) -> None:
        self._ortho_matrix = ortho_matrix
        self._mutex_groups: list[MutexGroupPolicy] = list(mutex_groups or [])

    @property
    def mutex_groups(self) -> tuple[MutexGroupPolicy, ...]:
        return tuple(self._mutex_groups)

    def replace_mutex_groups(self, mutex_groups: Sequence[MutexGroupPolicy]) -> None:
        """替换互斥策略；准入结果只随冲突条件（互斥组/策略）变化。"""
        self._mutex_groups = list(mutex_groups)

    def load_mutex_groups_from_config(self, config_path: str | Path) -> tuple[MutexGroupPolicy, ...]:
        """从与 mall_ab_layers.json 同结构的配置文件读取顶层 mutex_groups 声明。"""
        payload = json.loads(Path(config_path).read_text(encoding="utf-8"))
        groups = parse_mutex_groups(payload.get("mutex_groups", []))
        self._mutex_groups = list(groups)
        return groups

    def assign_and_admit_batch(
        self,
        identities: Sequence[ShopperIdentity],
        enforce_guards: bool = True,
    ) -> tuple[list[MultiLayerAssignmentVerdict], AdmissionBatchVerdict]:
        """先执行 M2 确定性多层分流，再对整批执行互斥准入仲裁。"""
        verdicts = self._ortho_matrix.assign_batch(identities, enforce_guards=enforce_guards)
        batch_verdict = self.admit_batch(verdicts)
        return verdicts, batch_verdict

    def admit_batch(
        self,
        verdicts: Sequence[MultiLayerAssignmentVerdict],
    ) -> AdmissionBatchVerdict:
        """对已生成的多层裁决单执行同批互斥准入仲裁。"""
        return arbitrate_batch(verdicts=verdicts, mutex_groups=self._mutex_groups)

    def filter_guardrail_events(
        self,
        batch_verdict: AdmissionBatchVerdict,
        events: Sequence[GuardrailMetricEvent],
    ) -> list[GuardrailMetricEvent]:
        """
        过滤未放行实验的护栏事件：被抑制层的后续成交/加购不得计入该实验护栏。

        判定依据为 (request 路由身份, layer_id)：若该请求在该层的曝光被准入单抑制，
        则其对应护栏事件一律剔除。
        """
        # 建立 routing_key -> 被抑制层集合 的索引
        suppressed_index: dict[str, set[str]] = {}
        for request_verdict in batch_verdict.request_verdicts:
            if request_verdict.suppressed_layers:
                suppressed_index[request_verdict.routing_key] = set(
                    request_verdict.suppressed_layers
                )

        accepted: list[GuardrailMetricEvent] = []
        for event in events:
            shopper_key = f"shopper:{event.shopper_id.strip()}" if event.shopper_id.strip() else ""
            suppressed_layers = suppressed_index.get(shopper_key)
            if suppressed_layers is not None and event.layer_id in suppressed_layers:
                continue
            accepted.append(event)
        return accepted

    def effective_ratio_map_for(
        self,
        batch_verdict: AdmissionBatchVerdict,
        layer_id: str,
    ) -> dict[str, float]:
        """返回某层按实际放行重算的期望比例，供 SRM 偏斜检测替换静态配额期望。"""
        baseline = batch_verdict.baseline_for(layer_id)
        if baseline is None:
            raise KeyError(f"no effective exposure baseline for layer {layer_id}")
        return dict(baseline.effective_ratio_map)


def parse_mutex_groups(raw_groups: Sequence[dict[str, Any]]) -> tuple[MutexGroupPolicy, ...]:
    """解析配置文件中的互斥组声明，并校验实验 ID 不重复出现在多个互斥组内。"""
    parsed: list[MutexGroupPolicy] = []
    seen_experiments: dict[str, str] = {}
    for raw in raw_groups:
        group = MutexGroupPolicy.from_dict(raw)
        if not group.experiment_ids:
            raise ValueError(
                f"mutex group {group.mutex_group_id} must declare at least one experiment"
            )
        if len(set(group.experiment_ids)) != len(group.experiment_ids):
            raise ValueError(
                f"duplicate experiment_id inside mutex group {group.mutex_group_id}"
            )
        for exp_id in group.experiment_ids:
            if exp_id in seen_experiments:
                raise ValueError(
                    f"experiment {exp_id} declared in multiple mutex groups: "
                    f"{seen_experiments[exp_id]} vs {group.mutex_group_id}"
                )
            seen_experiments[exp_id] = group.mutex_group_id

        declared = set(group.experiment_ids)
        policy_ids = {p.experiment_id for p in group.policies}
        unknown = policy_ids - declared
        if unknown:
            raise ValueError(
                f"policy references undeclared experiments in {group.mutex_group_id}: "
                f"{sorted(unknown)}"
            )
        parsed.append(group)

    return tuple(sorted(parsed, key=lambda g: g.mutex_group_id))
