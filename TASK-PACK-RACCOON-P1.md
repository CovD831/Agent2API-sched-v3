# 任务包：小浣熊（raccoon）调度加固一期 R1–R5（只构建＋自测，不部署）

工作目录就是本 worktree（分支 raccoon-hardening-p1，基线 HEAD 06a07b9）。
**只改本 worktree 内的文件。** 完整规格在 `~/workspace/hk-monitor/raccoon-scheduling-hardening-spec-20261201.md`（可读，在本目录外，只读不改）。

## 范围（本单只做这些）

### R1 单号节律整形（raccoon 专属）
- 每号速率天花板（单位时间 attempt 上限）＋爆发/休息周期：允许 maxConcurrent 打满的爆发窗，爆发后必须休息窗；参数全可配、初始值保守（建议初始：爆发窗 10 分钟、休息窗 20 分钟、速率天花板先给一个保守常量并留 cohort 覆盖点，见 R5）。
- 逐号作息错峰：活跃相位按 account id 哈希逐号偏移，禁止全池同起同落。
- 周期动作（usage 轮询、auto_checkin）逐号抖动：调度时刻按号加确定性抖动偏移，不整点齐步。
- 请求间隔随机抖动：同号相邻 attempt 间最小间隔＋随机抖动。
- **sticky 不动**：整形只作用于号间长期节律与新会话选号，不得改 route_sticky.rs 的粘性语义。

### R2 模型配餐（选号层软约束，仅 raccoon）
- 选号打分中加入软约束项：同等条件优先「当日（滚动日窗）已承接模型种数少」的 raccoon 号接新模型请求。
- 只摊真实需求，不造假流量；不改档内 provider 顺序、不改既有排除名单；其他 provider 选号零影响。

### R3 200109/受限隔离＋份额健康闸门（合并实现）
- 错误签名识别：响应/错误中含 `200109` 或「模型调用功能已暂时受限」→ 该 raccoon 号进 `restricted` 休息态：缺省 4 小时（可配），期内零 attempt；到期后小流量试探（先放少量 attempt，成功才完全复出）。
- 受限事件逐号落账：时间、模型、事发前 1h 该号 attempt 数（落到现有 usage_records/事件存储里最合适的位置，注明选择）。
- 全池健康闸门：滚动 1h 全池 200109 计数 ≥5（可配）→ 自动收窄 raccoon 在各档 attempt 份额（降权非摘除）；连续 2h 低于阈值才恢复。
- **份额软上限与健康收窄共用同一执行点**：raccoon 在 deepseek 档 attempt 份额软上限初始 70%（可配），保第二条腿温热。实现一个统一的 raccoon 份额闸门（share gate），上限值＝min(配置软上限, 健康收窄值)。
- **不动 policy-cooldown 骨架**：account_store/policy_cooldowns.rs 的既有语义（尤其「一模型出错停整号 1 小时」）不在本单范围，不要改它的判定逻辑；R3 是新增签名语义，尽量走新增路径。

### R4 陈旧余额保护
- 账号 usage 数据龄 >30 分钟（可配）→ 调度视余额未知：该号在选号排序中降权（排在数据新鲜号之后），且不按陈旧 remaining 做 skip/跳过判断。
- 全池 usage 刷新成功率（滚动 15 分钟）低于阈值（给可配常量）→ 只产生告警事件（走现有 panel_events/告警通道），**不动路由**。
- 抖动兼容：R1 的轮询抖动幅度必须保证正常数据龄不被推出 30 分钟阈值（抖动上限 < 阈值的一半，在代码/注释中写明约束）。

### R5 埋点（只埋点与出数口径，不跑实验）
- raccoon 启用号可打 cohort 标签（账号级配置字段，如 cohort = "low-ceiling" / "high-ceiling"），R1 的速率天花板按 cohort 取值。
- 出数口径：能按 cohort 汇总 attempt 量、200109 次数、事发前 1h 速率/模型种数分布——实现为一个可调用的统计函数/查询＋测试，不做 UI。

## 关键文件线索（主管侦察，自己再核）
- 选号/轮转：`desktop-tauri/src-tauri/server/src/server/core/upstream/rotate.rs`、`account_order.rs`、`account_order_balance.rs`、`upstream/scheduler_bridge.rs`
- 错误策略：`core/upstream/error_policy.rs`（**注意：loomy M12 可能相邻改这块——如你判断必须大改此文件，在 BUILD-NOTES 中标注冲突风险，优先用新增文件/新增分支实现**）
- 冷却既有件：`core/account_store/policy_cooldowns.rs`（只读参考，不改语义）
- sticky：`core/upstream/route_sticky.rs`（不改）
- usage：`core/upstream/usage.rs`、`core/usage_query*`、`core/usage_records*`；签到：`core/auto_checkin.rs`
- raccoon 账号：`core/account_store/raccoon_accounts.rs`、`plugin_accounts.rs`
- limiter：`core/limiter/evaluate.rs` 等（速率天花板可参考其形态）

## 纪律
- 每模块独立可回滚：尽量每模块独立文件/独立提交粒度，模块间不互相硬依赖。
- 参数全可配：走现有配置/常量模式，初始值保守，并在 BUILD-NOTES 里列全参数清单与初始值。
- 测试只用合成数据：不连生产库、不碰任何真实凭据；为每模块写单元测试（沿用仓库现有 `*_tests.rs` 形态），覆盖：节律整形状态机、配餐软约束排序、200109 签名识别＋restricted 零 attempt＋试探复出、份额闸门收窄/恢复、陈旧余额降权、cohort 出数。
- `cargo test` 只跑与本单相关的模块测试（全量太慢可注明）；`cargo check` 必须过。

## 交付
- 代码留在本 worktree（可 git add/commit 到 raccoon-hardening-p1 分支，分模块提交更好）。
- 写 `BUILD-NOTES-RACCOON-P1.md`（worktree 根）：各模块实现要点与落点文件、参数清单与初始值、自测命令与结果原文摘录、与 loomy 在飞模块（mod.rs/model_gate.rs/error 语义层）的冲突清单（无则明说无）、未决问题。
- 不部署、不改 worktree 外任何文件。
