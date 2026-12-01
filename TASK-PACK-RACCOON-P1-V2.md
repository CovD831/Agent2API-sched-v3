# 任务包 V2（取代 V1 的执行方式，范围不变）

范围与验收口径仍以 `TASK-PACK-RACCOON-P1.md` 为准。本文件只规定**施工顺序与禁令**，上一轮 agent 探索 41 分钟零落盘已被杀，本轮必须先落盘再接线。

## 强制施工顺序
1. **第一步就写代码**：新建 `desktop-tauri/src-tauri/server/src/server/core/upstream/raccoon_guard.rs`（纯逻辑模块）＋`raccoon_guard_tests.rs`，在 `core/upstream/mod.rs` 注册，立即 `cargo test raccoon_guard` 跑绿。模块内实现 R1–R5 的全部纯逻辑：
   - R1：单号节律状态机（爆发窗/休息窗状态转移、速率天花板按 cohort 取值、逐号相位哈希偏移、请求最小间隔＋确定性伪随机抖动——抖动用 account id 哈希做种子，不用系统随机源，保证可测）。
   - R2：配餐软约束打分函数（输入候选号的当日模型种数与既有排序键，输出调整后排序；种数少者优先，其余键不变）。
   - R3：签名识别函数（body 文本含 `200109` 或「模型调用功能已暂时受限」→ Restricted）、restricted 状态（到期时间、期内零 attempt 判定、到期试探配额）、份额闸门（软上限 70% 与健康收窄取 min；1h 计数 ≥5 收窄、连续 2h 低于阈值恢复的状态机）。
   - R4：数据龄判定（>30min 视为未知）与排序降权键、刷新成功率统计与告警判定（只返回告警事件，不动路由）。
   - R5：cohort 标签类型与按 cohort 汇总统计函数（attempt 数、200109 数、事发前 1h 速率/模型种数分布的数据结构与聚合函数）。
   - 全部参数集中在一个 `RaccoonGuardConfig` 结构体＋`Default` 保守初始值，逐项注释。
2. **第二步才接线**（每处钩子保持最小 diff）：
   - 选号排序钩子：`core/account_order.rs` 或 `core/upstream/rotate.rs` 中 raccoon 候选排序处，调用 R2 打分与 R4 降权键；R1 节律在 attempt 发起前做准入判定（找 rotate/scheduler_bridge 中最薄的准入点）。
   - 错误钩子：`core/upstream/error_policy.rs` 的 decide 之后或调用方，raccoon 且签名命中 → 走 R3 restricted 落账＋状态置位（**不改 decide 本体判定、不改 policy_cooldowns.rs**）。
   - 份额闸门钩子：`core/upstream/scheduler_bridge.rs` 或档级选号入口，raccoon attempt 占比超闸门值时跳过 raccoon 候选。
   - 周期动作抖动：`core/auto_checkin.rs` 与 usage 轮询调度处按号加 R1 抖动偏移；若落点太深，只在调度时刻计算处加一个 helper 调用并注明。
   - 接线若某处成本过高（需大改），**不要硬啃**：在 BUILD-NOTES 中写明该钩子未接、原因与建议落点，其余照常交付。
3. **收尾**：`cargo check` 必过；`cargo test raccoon_guard` 及受接线影响的既有模块测试跑一遍，结果原文摘进 `BUILD-NOTES-RACCOON-P1.md`（含参数清单与初始值、落点文件、冲突清单、未决问题）；分模块 git commit。

## 阅读禁令
- 只许读：本包两文件、规格文件、`core/upstream/mod.rs`、`core/upstream/error_policy.rs`、`core/upstream/rotate.rs`、`core/upstream/scheduler_bridge.rs`、`core/account_order.rs`、`core/account_order_balance.rs`、`core/auto_checkin.rs`、`core/account_store/raccoon_accounts.rs`、`core/account_store/policy_cooldowns.rs`（只读参考）。
- 禁止全仓 grep 漫游；缺信息先用已读文件推断，推断写进 notes。
- sticky 文件 `route_sticky.rs` 不读不改。
