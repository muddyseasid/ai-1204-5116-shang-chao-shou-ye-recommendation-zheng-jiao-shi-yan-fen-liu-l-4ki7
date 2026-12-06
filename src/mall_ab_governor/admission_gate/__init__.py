"""M8 同批请求互斥实验准入裁决（重点实验保量优先 × 各组最小样本）公开门面。"""

from mall_ab_governor.admission_gate.contracts import (
    AdmissionBatchVerdict,
    AdmissionRequestVerdict,
    EffectiveExposureBaseline,
    ExperimentCandidate,
    ExperimentPolicy,
    MutexGroupPolicy,
    SuppressionRecord,
)
from mall_ab_governor.admission_gate.service import AdmissionGateService

__all__ = [
    "AdmissionBatchVerdict",
    "AdmissionRequestVerdict",
    "EffectiveExposureBaseline",
    "ExperimentCandidate",
    "ExperimentPolicy",
    "MutexGroupPolicy",
    "SuppressionRecord",
    "AdmissionGateService",
]
