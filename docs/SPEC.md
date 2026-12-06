# 契约规范与状态传播架构（SPEC）

## 1. 业务目标与核心对象

本系统处理**商超导购首页流量请求与正交实验层分桶配置**，输出**确定性无污染分流裁决单**（`MultiLayerAssignmentVerdict`）、**同批互斥实验准入单**（`AdmissionBatchVerdict`，同一会员在每个互斥组内至多放行一个实验）与 **SRM 偏斜 / 护栏击穿自动回切凭证**（`RollbackVoucher`）。

## 2. 模块依赖拓扑（严格无环 DAG）

所有跨模块依赖仅通过对方子包的 `contracts.py`、`service.py` 或 `__init__.py` 公开门面衔接，禁止直接导入兄弟子包的 `*_engine.py` 私有实现：

```text
M1 shopper_hash_router (leaf)
M3 traffic_epoch_store (leaf, uses core.ab_wal_db)
  ├─> M2 ortho_layer_matrix  (consumes M1 + M3)
  ├─> M4 srm_chi_detector    (consumes M3.contracts)
  ├─> M5 gmv_guardrail_watch (consumes M3.contracts)
  ├─> M6 auto_rollback_switch(consumes M3 + M4.contracts + M5.contracts)
  ├─> M8 admission_gate      (consumes M2 + M5.contracts；输出实际放行基线回灌 M4)
  └─> M7 experiment_verdict_db(consumes core + M2/M3/M4/M5/M6/M8.contracts)
```

### 2.1 M8 互斥实验准入裁决语义

1. **同批互斥，仅放一个**：同一会员在同一 `mutex_group_id` 内命中多个实验时，按
   `重点实验保量优先（priority + priority_reserve）> 各组最小样本紧迫度（min_sample_size 缺口）>
   确定性字典序/哈希槽位破平局` 的次序裁决，最终只放行一个实验；未胜出实验标记 `SUPPRESSED`，
   不产生曝光，其后续成交/加购事件不得计入自身护栏（由 `AdmissionGateService.filter_guardrail_events` 剔除）。
2. **准入单随批次确定**：裁决只依赖本批 M2 分流结果与互斥策略，同批重跑逐字节一致；
   仅当冲突条件（互斥组声明或策略参数）变化时结论才改变。
3. **期望按实际放行重算**：准入抑制改变真实曝光口径后，SRM 卡方检验必须以
   `EffectiveExposureBaseline.effective_ratio_map` 替换静态权重期望；整层被全量抑制时
   有效配额为 0，由零配额泄漏/零样本保护路径兜底。
4. **整层槽位守恒**：准入只决定曝光与否，不修改 M1 最大余额法槽位分摊表，
   `sum(slot_count) == total_slots` 与每批 `曝光数 + 抑制数 == 批大小` 同时成立。

## 3. 跨模块状态与版本传播链路

1. **配置版本提交（M3 `traffic_epoch_store`）**：在 SQLite WAL `BEGIN IMMEDIATE` 事务内通过 `WHERE layer_id = ? AND epoch_version = ?` 乐观锁推进 `epoch_version`，重新计算规范化 SHA-256 `config_digest`，记录 `epoch_history`，并向 `ConfigDigestCache` 发射失效事件。
2. **路由表同步失效（M3 → M2 `ortho_layer_matrix`）**：M2 读取活跃 WAL 版本，经 `get_cached_artifact(epoch, builder)` 按 `(layer_id, epoch_version, config_digest)` 获取槽位计划。一旦 M3 提交新版本或回切基线，旧路由缓存立即驱逐并按 M1 最大余额法重建新槽位表。
3. **版本对齐的监测评估（M3 → M4 / M5）**：M4（SRM 卡方检验）与 M5（客单价/加购率护栏）将目标 `epoch_version` 与 `config_digest` 绑定写入 `SrmEvaluationReport` 与 `GuardrailWatchReport`。
4. **原子熔断回切（M4 / M5 → M6 → M3）**：M6 先校验报告携带的版本号与摘要是否匹配当前 WAL 活跃版本（拦截陈旧滞后告警）；确认击穿后调用 M3 原子回切至 100% 基线桶（`status = "ROLLED_BACK"`），驱逐 M2 路由缓存，并签发 HMAC-SHA256 `RollbackVoucher`。
5. **审计落账与流量守恒核验（M2 / M4 / M5 / M6 → M7）**：M7 将裁决单、巡检记录与回切凭证持久化至 SQLite WAL，核验每层分配总数等于裁决单总数且回切后 100% 命中基线桶，并支持原子写出 JSON 审计报告。

## 4. 核心数据表结构（SQLite WAL）

| 表名 | 主键 | 用途 |
| --- | --- | --- |
| `traffic_epochs` | `layer_id` | 保存各正交层当前活跃 `epoch_version`、`config_digest`、`status` 与分桶规则 JSON |
| `epoch_history` | `history_id` (`UNIQUE(layer_id, epoch_version)`) | 不可变流量版本变更审计历史 |
| `verdict_records` | `verdict_id` | 保存每次首页请求的跨层分流裁决单与集群快照摘要 |
| `rollback_vouchers` | `voucher_id` | 保存带 HMAC-SHA256 签名的自动/手动回切凭证与证据快照 |
| `inspection_records` | `inspection_id` | 保存 SRM 卡方、客单价/加购率护栏巡检明细及 `kind='ADMISSION'` 的互斥准入单（含抑制凭证与实际放行基线） |

## 5. HTTP 与 CLI 契约

- HTTP 健康检查与契约清单：`GET /healthz`、`GET /routes`
- 读写接口：`GET /api/epochs`、`GET /api/audit/orthogonality`、`GET /api/ledger/summary`、`POST /api/assign`、`POST /api/admission/batch`、`POST /api/epochs/advance`（乐观锁冲突返回 `409 Conflict`）、`POST /api/srm/check`（支持 `effective_ratio_map` 按实际放行重算期望）、`POST /api/guardrail/check`、`POST /api/rollback/evaluate`、`POST /api/rollback/manual`、`POST /api/ledger/export`
- CLI 子命令：`demo`、`degraded`、`assign`、`admit-batch`、`check-srm`、`rollback`
