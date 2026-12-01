# BUILD NOTES — raccoon 调度加固一期（R1–R5）

分支 `raccoon-hardening-p1`（worktree `~/workspace/sched-v3-src-raccoon`，基线 HEAD 06a07b9）。
状态：**纯逻辑层已建成并自测全绿（commit fcf76fd）；接线层未落**（原因见 §4）。
未部署、未碰生产、未碰主树。

## 1. 已交付：纯逻辑层
文件：`desktop-tauri/src-tauri/server/src/server/core/upstream/raccoon_guard.rs`
＋`raccoon_guard_tests.rs`，`upstream/mod.rs` 仅加一行 `pub(crate) mod raccoon_guard;`。
无副作用纯判定/状态转移，std-only，非测试代码零 unwrap/panic（遵 upstream 硬约束），
抖动全部用账号 id FNV-1a 哈希做确定性种子（可复现可测）。

- R1：`RhythmState`＋`rhythm_advance/rhythm_decide/rhythm_record_attempt`
  （爆发窗→休息窗状态机、滚动 1h 天花板按 cohort 取值、最小间隔＋哈希抖动）；
  `phase_offset_ms` 逐号作息相位；`periodic_jitter_ms` 周期动作逐号抖动。
- R2：`variety_order`＋`candidate_key`（新鲜度, 模型种数）组合排序键。
- R3：`detect_restriction`（200109／「模型调用功能已暂时受限」两签名）；
  `RestrictedState`＋`restricted_decide/record_probe`（期内零 attempt、到期试探配额）；
  `ShareGate`（份额软上限与健康收窄共用执行点：effective = min(软上限, 收窄值)；
  1h 计数 ≥ 阈值收窄、连续低于阈值满恢复时长才恢复）；`share_allows` 占比判定；
  `RestrictionEvent` 落账结构（时间/模型/事发前 1h attempt 数/事发前日窗模型种数）。
- R4：`balance_freshness`（龄 > 阈值＝Stale、无数据＝Unknown）、`freshness_rank`、
  `refresh_health_alert`（成功率跌破只产出告警布尔，不动路由；带最小样本门）。
- R5：`Cohort`（low-ceiling/high-ceiling/untagged，含 parse/label）、
  `AttemptSample`/`CohortReport`＋`cohort_report` 按 cohort 汇总
  （attempt 量、200109 数、事发画像 (速率, 模型种数) 列表）。只埋点与出数口径，未跑实验。

## 2. 参数清单与初始值（RaccoonGuardConfig::default，集中可配）
| 参数 | 初始值 | 说明 |
|---|---|---|
| burst_window_ms | 600,000（10min） | 爆发窗 |
| rest_window_ms | 1,200,000（20min） | 爆发后休息窗 |
| ceiling_low_per_hour | 30 | R5 低天花板 cohort |
| ceiling_high_per_hour | 60 | R5 高天花板 cohort |
| ceiling_default_per_hour | 45 | 未打标缺省 |
| min_interval_ms | 1,500 | 同号 attempt 最小间隔（另加抖动） |
| jitter_max_ms | 4,000 | 间隔抖动上限 |
| phase_spread_ms | 7,200,000（2h） | 逐号作息相位散布 |
| periodic_jitter_max_ms | 600,000（10min） | 周期动作抖动上限；代码内测试断言 < stale_after/2（R4 兼容约束） |
| restricted_default_ms | 14,400,000（4h） | 上游未自报时长时缺省（规格缺省 4h） |
| probe_quota / probe_window_ms | 3 / 1,800,000（30min） | 到期试探配额 |
| health_threshold_per_hour | 5 | 全池 1h 200109 收窄阈值（规格初始 ≥5） |
| health_narrowed_share_pct | 30 | 收窄后份额上限 |
| health_recover_ms | 7,200,000（2h） | 连续低于阈值恢复时长（规格 2h） |
| share_cap_pct | 70 | deepseek 档份额软上限（规格初始 70%） |
| stale_after_ms | 1,800,000（30min） | usage 数据龄阈值（规格 30min） |
| refresh_alert_below_pct | 50 | 刷新成功率告警线（规格只给「跌破阈值」，数值待标定） |
| refresh_alert_min_samples | 10 | 告警最小样本（防小样本误报，主管加） |

## 3. 自测结果（原文）
命令：`cargo test -j 1 -p agent2api-server raccoon_guard`
（在 worktree 的 desktop-tauri/src-tauri/server 目录；本 VM 内存紧，须 -j 1；
workspace 解析需临时 stub `desktop-tauri/src-tauri/src/lib.rs`，测后已删除，
与 loomy M12 勘察期同款处理。）
```
test server::core::upstream::raccoon_guard::tests::jitter_is_deterministic_and_bounded ... ok
test server::core::upstream::raccoon_guard::tests::restricted_blocks_then_probes ... ok
test server::core::upstream::raccoon_guard::tests::cohort_reporting ... ok
test server::core::upstream::raccoon_guard::tests::rhythm_ceiling_by_cohort ... ok
test server::core::upstream::raccoon_guard::tests::rhythm_burst_then_rest ... ok
test server::core::upstream::raccoon_guard::tests::restriction_signature_detection ... ok
test server::core::upstream::raccoon_guard::tests::share_gate_narrows_and_recovers ... ok
test server::core::upstream::raccoon_guard::tests::stale_balance_rules ... ok
test server::core::upstream::raccoon_guard::tests::variety_prefers_fewer_models ... ok
test result: ok. 9 passed; 0 failed; 0 ignored; 0 measured; 450 filtered out
```
全量 lib 编译通过（224 条既有 warning，与本模块无关）。未跑全量 459 项回归
（逻辑层为纯新增文件＋mod.rs 一行注册，对既有路径零侵入；全量回归留待接线后）。

## 4. 未落：接线层（诚实标注）
三轮 harness 派工均在探索期零落盘被主管止损（41min／20min／25min），
接线改由后续单独派工。落点已侦察钉死（见 TASK-PACK-RACCOON-P1-WIRING.md）：
- 准入（R1/R3）：scheduler_bridge.rs `is_single_account_limiter_blocked`(~556)/
  `try_select_fast`(~331) 的 raccoon 候选过滤处＋进程内状态表。
- 错误钩子（R3）：provider_loop.rs `forward_with_providers`(~440) 错误体路径；
  **注意与 loomy 在飞改动同文件（见 §5），须等 loomy 落地后再接或协调。**
- 份额闸门（R3）：rotate.rs `accounts_in_providers`(~527)/`scoped_accounts`(~543) 附近。
- 排序（R2/R4）：account_order.rs `sorting`(~177) 后对 raccoon 做稳定重排
  （不新增 AccountSortRule 配置项）；models_today 数据源（usage_records 当日
  模型集合）未核实，取不到时以 0 计——数据缺口待接线时确认。
- 周期抖动（R1）：auto_checkin.rs 与 usage 轮询逐号调度处。
- sticky 未动（route_sticky.rs 未读未改）；policy_cooldowns.rs 未动；
  error_policy.rs decide 本体未动。

## 5. 与 loomy 在飞模块的冲突清单
loomy 模块 1+2 在主树 sched-v3-src 以**未提交**形态在飞（2026-12-01 04:59
已有完成回执，但工作树仍是未提交改动）。主树当前改动文件：
config/parse.rs、config/types.rs、core/mod.rs、core/scheduled_tasks.rs、
upstream/aggregate.rs、upstream/mod.rs、upstream/provider_loop.rs、
upstream/sse.rs，及新增 upstream/model_gate.rs。
- **upstream/mod.rs：双方都改**（彼注册 model_gate、我注册 raccoon_guard）——
  合并时必有文本冲突，量级一行对一行，手工可解。
- **upstream/provider_loop.rs：彼已改、我未改**——本分支当前零冲突；
  但 R3 错误钩子的计划落点正在此文件，后续接线必须在 loomy 落地后基于新版接，
  或与 loomy 侧协调落点，否则必冲突。
- 其余文件（aggregate/sse/config/scheduled_tasks）与本分支零交集。
- error 语义层：本模块未碰 error_policy.rs，与 M12 相邻但无重叠；
  R3 签名识别是独立纯函数，不改既有错误分类语义。

## 6. 未决问题
1. 接线派工方式：harness（deepseek）在本仓探索成本过高三轮皆零落盘，
   建议接线改由主管亲接或换更小粒度逐钩派工。
2. refresh_alert_below_pct=50 为暂定值，规格只说「跌破阈值」，待监控基线标定。
3. R1 天花板初始值（30/45/60 次/小时）为保守占位，正式值等 R5 cohort 标定。
4. models_today 的数据源未核实（usage_records 是否有当日逐号模型集合口径）。
5. restricted 状态与 ShareGate 的持久化/进程内选型未定（接线时定；
   逻辑层按进程内状态设计，重启即清——与既有 limiter 形态一致性待核）。
