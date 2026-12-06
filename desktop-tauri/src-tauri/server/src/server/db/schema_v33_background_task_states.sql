-- ── 版本 33：后台任务状态逐键持久化表 ──────────────────────────────────────
-- 拆分原先整体塞在 kv.backgroundTaskState 的数 MB JSON 大对象，
-- 每次状态落盘仅按脏键单行 UPSERT，彻底消除后台轮询触发的 SQLite 写放大。
CREATE TABLE IF NOT EXISTS background_task_states (
    key        TEXT PRIMARY KEY,
    value      TEXT NOT NULL,
    updated_at INTEGER NOT NULL DEFAULT 0
);
