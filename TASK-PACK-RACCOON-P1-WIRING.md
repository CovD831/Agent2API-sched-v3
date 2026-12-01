# 接线包（R1–R5 第二步，仅薄钩子）

纯逻辑层已完成并提交（commit fcf76fd）：`core/upstream/raccoon_guard.rs`＋测试 9/9 绿。
本包只做接线，**不许再改 raccoon_guard 的逻辑**（缺函数先在 notes 里记，不要扩写）。

## 落点（主管已侦察钉死，按此施工，不要另行漫游）
1. **准入钩子（R1 节律＋R3 restricted）**：`core/upstream/scheduler_bridge.rs` 的
   `is_single_account_limiter_blocked`（约 556 行）是现成的单号准入判定形态；
   在其相邻处或 `try_select_fast`（331 行）的 raccoon 候选过滤处，加 raccoon 专属
   准入：provider == "raccoon" 时，用进程内状态表（Mutex<HashMap<account_id, (RhythmState, Option<RestrictedState>)>，
   放 scheduler_bridge 或 raccoon_guard 相邻的新小文件 `raccoon_guard_state.rs`）调
   `rhythm_advance + rhythm_decide` 与 `restricted_decide`，非 Allowed/Blocked 即跳过该候选。
   状态表同时提供 record_attempt / record_restriction 的写入函数。
2. **错误钩子（R3 落账＋置位）**：在 `core/upstream/provider_loop.rs` 的
   `forward_with_providers`（440 行）处理上游错误体的路径上（或 error_policy
   decide 的调用方），当 provider == "raccoon" 且 `detect_restriction(body_text)`
   命中：调状态表置 restricted（缺省 4h）、ShareGate::record_event，并组装
   RestrictionEvent 落账（写现有 usage_records/panel_events 中最现成的一条，
   选哪个在 notes 里注明）。**不改 error_policy.rs 的 decide 本体、不改 policy_cooldowns.rs。**
3. **份额闸门（R3）**：在 provider 候选链构建处（provider_loop 或 rotate 的
   `accounts_in_providers`/`scoped_accounts` 附近），按档统计滚动窗 raccoon
   attempt 占比，超 `ShareGate::effective_cap_pct` 时本轮跳过 raccoon 候选。
   若档级统计落点成本过高，只把 ShareGate 接到状态表＋提供
   `raccoon_share_allows(group, cfg)` 查询函数并在 notes 记未接点。
4. **排序钩子（R2＋R4）**：`core/account_order.rs` 的 `sorting`/`SortAccount`
   处：仅 provider == "raccoon" 时，在既有规则排序后做一次**稳定重排**：
   按 `candidate_key(freshness, models_today)` 调整（freshness 来自 usage 记录
   时间戳；models_today 来自 usage_records 当日该号已承接模型集合——取不到
   就以 0 计并在 notes 注明数据缺口）。不新增 AccountSortRule 配置项。
5. **周期抖动（R1）**：`core/auto_checkin.rs` 与 usage 轮询的逐号调度时刻处，
   加 `periodic_jitter_ms` 偏移；落点深则只加 helper 并注明未全接。

## 纪律
- 每接完一个钩子就 `cargo check -j 1 -p agent2api-server` 一次（在
  desktop-tauri/src-tauri/server 目录；workspace 解析需要
  desktop-tauri/src-tauri/src/lib.rs 临时 stub，验完删除并在 notes 注明）。
- 接不动的钩子：停手，在 BUILD-NOTES-RACCOON-P1.md 里写明原因与建议落点，
  不要为接线大改既有结构。
- 全程只许读：raccoon_guard.rs、scheduler_bridge.rs、provider_loop.rs、
  rotate.rs、account_order.rs、auto_checkin.rs、error_policy.rs（只读）。
- 完成或到点后：更新 BUILD-NOTES-RACCOON-P1.md（接线落点、未接清单、
  cargo check/test 输出摘录、冲突清单），git commit。
