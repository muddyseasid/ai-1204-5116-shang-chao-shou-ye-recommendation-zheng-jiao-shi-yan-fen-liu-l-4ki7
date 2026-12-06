"""M8 admission_gate 单元测试：互斥实验准入裁决、保量/最小样本仲裁与实际放行基线。"""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from mall_ab_governor.admission_gate.contracts import (
    ExperimentPolicy,
    MutexGroupPolicy,
    REASON_DETERMINISTIC_TIEBREAK,
    REASON_MIN_SAMPLE_URGENCY,
    REASON_PRIORITY_RESERVE,
)
from mall_ab_governor.admission_gate.service import AdmissionGateService, parse_mutex_groups
from mall_ab_governor.core.ab_wal_db import AbWalDatabase
from mall_ab_governor.gmv_guardrail_watch.contracts import GuardrailMetricEvent
from mall_ab_governor.shopper_hash_router.contracts import ShopperIdentity
from mall_ab_governor.shopper_hash_router.service import ShopperHashRouterService
from mall_ab_governor.ortho_layer_matrix.service import OrthoLayerMatrixService
from mall_ab_governor.traffic_epoch_store.contracts import EpochBucketRule
from mall_ab_governor.traffic_epoch_store.service import TrafficEpochStoreService


def _identity(index: int) -> ShopperIdentity:
    return ShopperIdentity(
        request_id=f"req_{index:03d}",
        shopper_id=f"mbr_{index:05d}",
        device_id=f"dev_{index:05d}",
        store_id="store_01",
        request_ts=1741000200 + index,
    )


class AdmissionGateTestBase(unittest.TestCase):
    """构造两层、各含一个跨层互斥实验的最小可复现分流环境。"""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db = AbWalDatabase(Path(self._tmp.name) / "admission.db")
        self.epoch_store = TrafficEpochStoreService(self.db)
        self.hash_router = ShopperHashRouterService(default_total_slots=10000)
        self.matrix = OrthoLayerMatrixService(self.epoch_store, self.hash_router)

        self.epoch_store.bootstrap_layer_spec(
            layer_id="layer_alpha",
            layer_name="实验层A",
            layer_salt="salt_alpha_unique",
            total_slots=10000,
            baseline_bucket_id="a_ctrl",
            buckets=[
                EpochBucketRule("a_ctrl", "exp_alpha", 0.5, True, 0, 2147483647),
                EpochBucketRule("a_treat", "exp_alpha", 0.5, False, 0, 2147483647),
            ],
        )
        self.epoch_store.bootstrap_layer_spec(
            layer_id="layer_beta",
            layer_name="实验层B",
            layer_salt="salt_beta_unique",
            total_slots=10000,
            baseline_bucket_id="b_ctrl",
            buckets=[
                EpochBucketRule("b_ctrl", "exp_beta", 0.5, True, 0, 2147483647),
                EpochBucketRule("b_treat", "exp_beta", 0.5, False, 0, 2147483647),
            ],
        )

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _gate(self, groups: list[MutexGroupPolicy]) -> AdmissionGateService:
        return AdmissionGateService(self.matrix, groups)

    def _identities(self, count: int) -> list[ShopperIdentity]:
        return [_identity(i) for i in range(count)]


class TestMutexGroupParsing(unittest.TestCase):
    """互斥组配置解析与非法声明拦截。"""

    def test_parses_and_sorts_groups(self) -> None:
        groups = parse_mutex_groups(
            [
                {
                    "mutex_group_id": "g_b",
                    "experiment_ids": ["e2", "e1"],
                    "policies": [
                        {"experiment_id": "e1", "priority": 3, "priority_reserve": 2, "min_sample_size": 5}
                    ],
                },
                {"mutex_group_id": "g_a", "experiment_ids": ["e3"], "policies": []},
            ]
        )
        self.assertEqual([g.mutex_group_id for g in groups], ["g_a", "g_b"])
        g_b = next(g for g in groups if g.mutex_group_id == "g_b")
        self.assertEqual(g_b.experiment_ids, ("e1", "e2"))
        policy = g_b.policy_for("e1")
        self.assertEqual(policy.priority, 3)
        self.assertEqual(policy.priority_reserve, 2)
        self.assertEqual(policy.min_sample_size, 5)
        # 未声明策略的实验回落到零值默认策略
        self.assertEqual(g_b.policy_for("e2"), ExperimentPolicy("e2"))

    def test_rejects_experiment_in_multiple_groups(self) -> None:
        with self.assertRaises(ValueError):
            parse_mutex_groups(
                [
                    {"mutex_group_id": "g1", "experiment_ids": ["e1", "e2"], "policies": []},
                    {"mutex_group_id": "g2", "experiment_ids": ["e2", "e3"], "policies": []},
                ]
            )

    def test_rejects_policy_for_undeclared_experiment(self) -> None:
        with self.assertRaises(ValueError):
            parse_mutex_groups(
                [
                    {
                        "mutex_group_id": "g1",
                        "experiment_ids": ["e1"],
                        "policies": [{"experiment_id": "e_ghost", "priority": 1}],
                    }
                ]
            )

    def test_rejects_empty_group(self) -> None:
        with self.assertRaises(ValueError):
            parse_mutex_groups([{"mutex_group_id": "g_empty", "experiment_ids": [], "policies": []}])


class TestExclusiveAdmission(AdmissionGateTestBase):
    """核心互斥语义：同批同一会员在同一互斥组内最多放行一个实验。"""

    def _single_group(self) -> MutexGroupPolicy:
        return MutexGroupPolicy(
            mutex_group_id="mg_ab",
            experiment_ids=("exp_alpha", "exp_beta"),
            policies=(
                ExperimentPolicy("exp_alpha", priority=5, priority_reserve=0, min_sample_size=0),
                ExperimentPolicy("exp_beta", priority=1, priority_reserve=0, min_sample_size=0),
            ),
        )

    def test_each_request_admits_at_most_one_experiment(self) -> None:
        gate = self._gate([self._single_group()])
        verdicts, batch = gate.assign_and_admit_batch(self._identities(60))
        self.assertEqual(batch.batch_size, 60)
        for request_verdict in batch.request_verdicts:
            self.assertLessEqual(len(request_verdict.admitted_experiments), 1)
            # 被抑制层与可曝光层互斥且不重不漏
            self.assertFalse(
                set(request_verdict.suppressed_layers)
                & set(request_verdict.exposure_eligible_layers)
            )

    def test_loser_experiment_is_suppressed_and_not_exposed(self) -> None:
        gate = self._gate([self._single_group()])
        _, batch = gate.assign_and_admit_batch(self._identities(40))
        # alpha 优先级更高，应在所有冲突中胜出
        self.assertEqual(batch.experiment_exposure_counts["exp_beta"], 0)
        self.assertGreater(len(batch.suppressions), 0)
        for suppression in batch.suppressions:
            self.assertEqual(suppression.suppressed_experiment_id, "exp_beta")
            self.assertEqual(suppression.winner_experiment_id, "exp_alpha")
            self.assertIn(suppression.reason, {REASON_PRIORITY_RESERVE, REASON_DETERMINISTIC_TIEBREAK})

    def test_no_conflict_when_only_one_group_experiment_hit(self) -> None:
        """未命中任何互斥实验冲突的请求不应产生抑制凭证。"""
        group = MutexGroupPolicy(
            mutex_group_id="mg_solo",
            experiment_ids=("exp_alpha",),
            policies=(ExperimentPolicy("exp_alpha", priority=1),),
        )
        gate = self._gate([group])
        _, batch = gate.assign_and_admit_batch(self._identities(20))
        self.assertEqual(len(batch.suppressions), 0)
        self.assertTrue(all(rv.admitted_experiments == ("exp_alpha",) for rv in batch.request_verdicts))


class TestArbitrationPolicy(AdmissionGateTestBase):
    """重点实验保量优先 与 各组最小样本 之间的裁决次序。"""

    def test_min_sample_urgency_lifts_equal_priority_experiment(self) -> None:
        group = MutexGroupPolicy(
            mutex_group_id="mg_ab",
            experiment_ids=("exp_alpha", "exp_beta"),
            policies=(
                ExperimentPolicy("exp_alpha", priority=2, min_sample_size=0),
                ExperimentPolicy("exp_beta", priority=2, min_sample_size=12),
            ),
        )
        gate = self._gate([group])
        _, batch = gate.assign_and_admit_batch(self._identities(40))
        # 同优先级下，beta 的最小样本目标在缺口补齐前持续获得优先权
        self.assertGreaterEqual(batch.experiment_exposure_counts["exp_beta"], 12)
        urgency_reasons = {s.reason for s in batch.suppressions}
        self.assertIn(REASON_MIN_SAMPLE_URGENCY, urgency_reasons)

    def test_priority_reserve_overrides_min_sample_urgency(self) -> None:
        group = MutexGroupPolicy(
            mutex_group_id="mg_ab",
            experiment_ids=("exp_alpha", "exp_beta"),
            policies=(
                ExperimentPolicy("exp_alpha", priority=10, priority_reserve=10, min_sample_size=0),
                ExperimentPolicy("exp_beta", priority=1, priority_reserve=0, min_sample_size=20),
            ),
        )
        gate = self._gate([group])
        _, batch = gate.assign_and_admit_batch(self._identities(30))
        # 重点实验保量优先：alpha 至少拿到 reserve 数量，即使 beta 最小样本缺口更大
        self.assertGreaterEqual(batch.experiment_exposure_counts["exp_alpha"], 10)
        reserve_reasons = [s for s in batch.suppressions if s.reason == REASON_PRIORITY_RESERVE]
        self.assertTrue(reserve_reasons)

    def test_deterministic_tiebreak_when_all_policies_equal(self) -> None:
        group = MutexGroupPolicy(
            mutex_group_id="mg_ab",
            experiment_ids=("exp_alpha", "exp_beta"),
            policies=(
                ExperimentPolicy("exp_alpha", priority=1),
                ExperimentPolicy("exp_beta", priority=1),
            ),
        )
        gate = self._gate([group])
        _, batch_first = gate.assign_and_admit_batch(self._identities(50))
        _, batch_second = gate.assign_and_admit_batch(self._identities(50))
        self.assertEqual(batch_first.to_dict(), batch_second.to_dict())
        # 完全同策略时必须出现确定性破平局裁决
        self.assertTrue(
            any(s.reason == REASON_DETERMINISTIC_TIEBREAK for s in batch_first.suppressions)
        )

    def test_rerun_produces_identical_admission_order(self) -> None:
        group = MutexGroupPolicy(
            mutex_group_id="mg_ab",
            experiment_ids=("exp_alpha", "exp_beta"),
            policies=(
                ExperimentPolicy("exp_alpha", priority=4, priority_reserve=5, min_sample_size=8),
                ExperimentPolicy("exp_beta", priority=2, priority_reserve=0, min_sample_size=6),
            ),
        )
        gate = self._gate([group])
        identities = self._identities(48)
        _, run_one = gate.assign_and_admit_batch(identities)
        # 打乱入参顺序后，按 request_id 归一的结论仍应稳定（批次 ID 随输入序列变化，
        # 但每个 request 的准入结论只取决于其分流命中与全局累计状态）
        _, run_two = gate.assign_and_admit_batch(list(reversed(identities)))
        winners_one = {rv.request_id: rv.admitted_experiments for rv in run_one.request_verdicts}
        winners_two = {rv.request_id: rv.admitted_experiments for rv in run_two.request_verdicts}
        self.assertEqual(winners_one, winners_two)


class TestEffectiveBaselineAndSlotConservation(AdmissionGateTestBase):
    """放行规则变化后按实际放行重算期望，且整层哈希槽位严格守恒。"""

    def _group(self, min_sample_size: int = 12) -> MutexGroupPolicy:
        # 同优先级 + 保量目标 + 最小样本目标：alpha 先补齐保量，之后 beta 凭最小样本
        # 紧迫度赢得部分冲突，从而产生部分抑制而非整层清零。
        return MutexGroupPolicy(
            mutex_group_id="mg_ab",
            experiment_ids=("exp_alpha", "exp_beta"),
            policies=(
                ExperimentPolicy("exp_alpha", priority=5, priority_reserve=6, min_sample_size=0),
                ExperimentPolicy("exp_beta", priority=5, priority_reserve=0, min_sample_size=min_sample_size),
            ),
        )

    def test_effective_ratio_reflects_actual_admission_and_sums_to_one(self) -> None:
        gate = self._gate([self._group()])
        _, batch = gate.assign_and_admit_batch(self._identities(40))
        baseline_alpha = batch.baseline_for("layer_alpha")
        baseline_beta = batch.baseline_for("layer_beta")
        self.assertIsNotNone(baseline_alpha)
        self.assertIsNotNone(baseline_beta)

        # beta 层部分请求被抑制，其曝光口径与原始配额必然不同
        self.assertGreater(baseline_beta.suppressed_exposure_count, 0)
        exposed_total = sum(baseline_beta.exposed_bucket_counts.values())
        self.assertEqual(
            exposed_total + baseline_beta.suppressed_exposure_count,
            batch.batch_size,
        )
        self.assertAlmostEqual(sum(baseline_beta.effective_ratio_map.values()), 1.0, places=9)

    def test_slot_conservation_holds_under_suppression(self) -> None:
        gate = self._gate([self._group()])
        _, batch = gate.assign_and_admit_batch(self._identities(40))
        for baseline in batch.effective_baselines:
            self.assertTrue(baseline.slot_conserved)
            self.assertEqual(baseline.total_slots, 10000)

        # 底层 M1 槽位分摊表本身不随准入改变
        for layer_id in ("layer_alpha", "layer_beta"):
            epoch = self.epoch_store.get_active_epoch(layer_id)
            plan, _ = self.matrix._get_layer_plan(epoch)  # type: ignore[attr-defined]
            self.assertEqual(plan.exact_slot_sum, plan.total_slots)

    def test_srm_uses_recomputed_effective_expectation(self) -> None:
        """以实际放行计数配合重算期望做 SRM 不应误报偏斜；静态期望则会误报。"""
        from mall_ab_governor.srm_chi_detector.service import SrmChiDetectorService

        gate = self._gate([self._group(min_sample_size=40)])
        _, batch = gate.assign_and_admit_batch(self._identities(120))
        detector = SrmChiDetectorService(alpha=0.001, min_samples=30)

        beta_epoch = self.epoch_store.get_active_epoch("layer_beta")
        beta_baseline = batch.baseline_for("layer_beta")
        effective_report = detector.evaluate_layer(
            beta_epoch,
            beta_baseline.exposed_bucket_counts,
            effective_ratio_map=beta_baseline.effective_ratio_map,
        )
        self.assertFalse(effective_report.breached)
        self.assertEqual(effective_report.status, "OK")
        # 报告中的期望比例确实来自实际放行基线而非静态 50/50
        detail_map = {d.bucket_id: d.expected_ratio for d in effective_report.bucket_details}
        for bid, ratio in beta_baseline.effective_ratio_map.items():
            self.assertAlmostEqual(detail_map[bid], ratio, places=9)

    def test_fully_suppressed_layer_srm_guarded_without_zero_division(self) -> None:
        """整层实验被准入全量抑制时，重算期望全为 0；有泄漏即报零配额泄漏，无泄漏则样本不足。"""
        from mall_ab_governor.srm_chi_detector.service import SrmChiDetectorService

        dominant = MutexGroupPolicy(
            mutex_group_id="mg_ab",
            experiment_ids=("exp_alpha", "exp_beta"),
            policies=(
                ExperimentPolicy("exp_alpha", priority=10, priority_reserve=100),
                ExperimentPolicy("exp_beta", priority=1),
            ),
        )
        gate = self._gate([dominant])
        _, batch = gate.assign_and_admit_batch(self._identities(40))
        beta_baseline = batch.baseline_for("layer_beta")
        self.assertEqual(sum(beta_baseline.exposed_bucket_counts.values()), 0)
        self.assertEqual(beta_baseline.suppressed_exposure_count, 40)

        detector = SrmChiDetectorService()
        beta_epoch = self.epoch_store.get_active_epoch("layer_beta")

        # 无任何观测流量：安全降级为样本不足，不抛除零异常
        quiet = detector.evaluate_layer(
            beta_epoch, {}, effective_ratio_map=beta_baseline.effective_ratio_map
        )
        self.assertEqual(quiet.status, "INSUFFICIENT_SAMPLE")
        self.assertFalse(quiet.breached)

        # 若有流量泄漏进全抑制层，按零配额泄漏检出
        leaked = detector.evaluate_layer(
            beta_epoch,
            {"b_ctrl": 5},
            effective_ratio_map=beta_baseline.effective_ratio_map,
        )
        self.assertEqual(leaked.status, "ZERO_QUOTA_LEAKAGE")
        self.assertTrue(leaked.breached)
        self.assertEqual(leaked.leaked_buckets, ("b_ctrl",))


class TestGuardrailExposureFiltering(AdmissionGateTestBase):
    """未胜出实验不得曝光，其后续成交也不能计入它的护栏。"""

    def test_suppressed_shopper_events_filtered_from_guardrail(self) -> None:
        group = MutexGroupPolicy(
            mutex_group_id="mg_ab",
            experiment_ids=("exp_alpha", "exp_beta"),
            policies=(
                ExperimentPolicy("exp_alpha", priority=10, priority_reserve=8),
                ExperimentPolicy("exp_beta", priority=1),
            ),
        )
        gate = self._gate([group])
        identities = self._identities(24)
        _, batch = gate.assign_and_admit_batch(identities)

        events: list[GuardrailMetricEvent] = []
        for identity in identities:
            events.append(
                GuardrailMetricEvent(
                    event_id=f"ev_alpha_{identity.request_id}",
                    layer_id="layer_alpha",
                    bucket_id="a_treat",
                    shopper_id=identity.shopper_id,
                    exposure_ts=identity.request_ts,
                    event_ts=identity.request_ts + 100,
                    order_amount_cents=8800,
                    added_to_cart=True,
                    ordered=True,
                )
            )
            events.append(
                GuardrailMetricEvent(
                    event_id=f"ev_beta_{identity.request_id}",
                    layer_id="layer_beta",
                    bucket_id="b_treat",
                    shopper_id=identity.shopper_id,
                    exposure_ts=identity.request_ts,
                    event_ts=identity.request_ts + 100,
                    order_amount_cents=6600,
                    added_to_cart=True,
                    ordered=True,
                )
            )

        filtered = gate.filter_guardrail_events(batch, events)
        suppressed_shoppers = {
            # routing_key 形如 shopper:mbr_00001
            rv.routing_key.split(":", 1)[1]
            for rv in batch.request_verdicts
            if "layer_beta" in rv.suppressed_layers
        }
        retained_beta_shoppers = {
            ev.shopper_id for ev in filtered if ev.layer_id == "layer_beta"
        }
        # 被抑制会员在 beta 层的成交一律不得进入护栏
        self.assertTrue(suppressed_shoppers.isdisjoint(retained_beta_shoppers))
        # alpha 层从未被抑制，其事件全部保留
        self.assertEqual(
            len([ev for ev in filtered if ev.layer_id == "layer_alpha"]),
            len(identities),
        )
        # 被剔除数量恰好等于 beta 抑制凭证数
        rejected = len(events) - len(filtered)
        self.assertEqual(rejected, len(batch.suppressions))


class TestConflictConditionSensitivity(AdmissionGateTestBase):
    """准入结果只随冲突条件（互斥组/策略）变化。"""

    def test_changing_policy_changes_outcome_otherwise_stable(self) -> None:
        identities = self._identities(40)
        group_beta_wins = MutexGroupPolicy(
            mutex_group_id="mg_ab",
            experiment_ids=("exp_alpha", "exp_beta"),
            policies=(
                ExperimentPolicy("exp_alpha", priority=1),
                ExperimentPolicy("exp_beta", priority=10, priority_reserve=10),
            ),
        )
        group_alpha_wins = MutexGroupPolicy(
            mutex_group_id="mg_ab",
            experiment_ids=("exp_alpha", "exp_beta"),
            policies=(
                ExperimentPolicy("exp_alpha", priority=10, priority_reserve=10),
                ExperimentPolicy("exp_beta", priority=1),
            ),
        )
        gate = self._gate([group_beta_wins])
        _, beta_batch = gate.assign_and_admit_batch(identities)

        gate.replace_mutex_groups([group_alpha_wins])
        _, alpha_batch = gate.assign_and_admit_batch(identities)

        self.assertNotEqual(
            beta_batch.experiment_exposure_counts,
            alpha_batch.experiment_exposure_counts,
        )
        self.assertGreater(beta_batch.experiment_exposure_counts["exp_beta"], 0)
        self.assertGreater(alpha_batch.experiment_exposure_counts["exp_alpha"], 0)

        # 恢复原冲突条件后结论复原
        gate.replace_mutex_groups([group_beta_wins])
        _, restored = gate.assign_and_admit_batch(identities)
        self.assertEqual(restored.to_dict(), beta_batch.to_dict())

    def test_batch_id_is_deterministic_under_same_conditions(self) -> None:
        group = MutexGroupPolicy(
            mutex_group_id="mg_ab",
            experiment_ids=("exp_alpha", "exp_beta"),
            policies=(ExperimentPolicy("exp_alpha", priority=2), ExperimentPolicy("exp_beta", priority=1)),
        )
        gate = self._gate([group])
        identities = self._identities(20)
        _, one = gate.assign_and_admit_batch(identities)
        _, two = gate.assign_and_admit_batch(identities)
        self.assertEqual(one.batch_id, two.batch_id)
        self.assertTrue(one.batch_id.startswith("batch_"))


class TestAdmissionLedgerPersistence(AdmissionGateTestBase):
    """准入单与抑制凭证需落入 M7 WAL 台账，支持审计回溯。"""

    def test_admission_batch_persisted_as_inspection_records(self) -> None:
        from mall_ab_governor.experiment_verdict_db.service import ExperimentVerdictDbService

        ledger = ExperimentVerdictDbService(self.db)
        group = MutexGroupPolicy(
            mutex_group_id="mg_ab",
            experiment_ids=("exp_alpha", "exp_beta"),
            policies=(
                ExperimentPolicy("exp_alpha", priority=8, priority_reserve=5),
                ExperimentPolicy("exp_beta", priority=1),
            ),
        )
        gate = self._gate([group])
        _, batch = gate.assign_and_admit_batch(self._identities(20))
        records = ledger.record_admission_batch(batch, recorded_at=1741009000)

        self.assertEqual(len(records), 1)
        record = records[0]
        self.assertEqual(record.kind, "ADMISSION")
        self.assertEqual(record.layer_id, "admission:mg_ab")
        self.assertEqual(record.config_digest, batch.batch_id)
        self.assertEqual(record.payload["batch_size"], 20)
        self.assertEqual(
            record.payload["experiment_exposure_counts"],
            batch.experiment_exposure_counts,
        )
        # 抑制凭证完整落库
        listed = ledger.list_inspections(kind="ADMISSION")
        self.assertEqual(len(listed), 1)
        self.assertEqual(
            len(listed[0].payload["suppressions"]),
            len(batch.suppressions),
        )
        # 实际放行基线随准入单一并持久化
        layer_ids = {b["layer_id"] for b in listed[0].payload["effective_baselines"]}
        self.assertEqual(layer_ids, {"layer_alpha", "layer_beta"})


if __name__ == "__main__":
    unittest.main()
