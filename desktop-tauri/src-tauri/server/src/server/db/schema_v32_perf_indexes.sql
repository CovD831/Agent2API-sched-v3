-- ── 版本 32：百万级日志 / 请求 / 签到 / 路由性能索引体系 ──────────────────────
-- 吸收上游 v41 / v43 核心索引优化并适配本地 v31 的 `detail_flags` 冷热拆分，
-- 消除切页（账号 / 签到 / 路由 / 请求日志 / 系统日志）时的全表扫描与临时排序。

-- 1. 签到记录（checkin_records）：移除冗余单列索引，补齐时间倒序与筛选复合索引
DROP INDEX IF EXISTS idx_checkin_records_ts;
DROP INDEX IF EXISTS idx_checkin_records_outcome;
DROP INDEX IF EXISTS idx_checkin_records_provider;
CREATE INDEX IF NOT EXISTS idx_checkin_records_ts_desc
  ON checkin_records(ts DESC, row_id DESC);
CREATE INDEX IF NOT EXISTS idx_checkin_records_provider_ts
  ON checkin_records(provider, ts DESC, row_id DESC);
CREATE INDEX IF NOT EXISTS idx_checkin_records_outcome_ts
  ON checkin_records(outcome, ts DESC, row_id DESC);
CREATE INDEX IF NOT EXISTS idx_checkin_records_source_ts
  ON checkin_records(source, ts DESC, row_id DESC);

-- 2. 系统日志（logs）：替换单列索引为倒序复合索引与「重要事件」局部索引
DROP INDEX IF EXISTS idx_logs_ts;
DROP INDEX IF EXISTS idx_logs_level;
DROP INDEX IF EXISTS idx_logs_category;
CREATE INDEX IF NOT EXISTS idx_logs_ts_id
  ON logs(ts DESC, id DESC, level);
CREATE INDEX IF NOT EXISTS idx_logs_level_id
  ON logs(level, id DESC);
CREATE INDEX IF NOT EXISTS idx_logs_level_ts_id
  ON logs(level, ts DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_logs_category_id
  ON logs(category, id DESC);
CREATE INDEX IF NOT EXISTS idx_logs_category_ts_id
  ON logs(category, ts DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_logs_important_id
  ON logs(id DESC, level)
  WHERE level <> 'debug';
CREATE INDEX IF NOT EXISTS idx_logs_important_ts_id
  ON logs(ts DESC, id DESC, level)
  WHERE level <> 'debug';

-- 3. 请求明细（requests）：时间倒序对齐、模型双列、成功/稀疏局部索引与路由流向/回放索引
DROP INDEX IF EXISTS idx_requests_ts;
CREATE INDEX IF NOT EXISTS idx_requests_ts
  ON requests(ts DESC, row_id DESC);

DROP INDEX IF EXISTS idx_requests_client_ts;
CREATE INDEX IF NOT EXISTS idx_requests_client_ts
  ON requests(client, ts DESC, row_id DESC);

DROP INDEX IF EXISTS idx_requests_api_key_ts;
CREATE INDEX IF NOT EXISTS idx_requests_api_key_ts
  ON requests(api_key_source, api_key_id, ts DESC, row_id DESC);

CREATE INDEX IF NOT EXISTS idx_requests_model_ts
  ON requests(model, ts DESC, row_id DESC);
CREATE INDEX IF NOT EXISTS idx_requests_upstream_model_ts
  ON requests(upstream_model, ts DESC, row_id DESC);

CREATE INDEX IF NOT EXISTS idx_requests_ok_ts
  ON requests(ts DESC, row_id DESC)
  WHERE status >= 200 AND status < 300 AND error IS NULL;

-- 结束时间表达式索引：供路由流向时间窗命中范围查找，避免全表扫描
CREATE INDEX IF NOT EXISTS idx_requests_finished_ts
  ON requests(ts + CASE WHEN duration_ms > 0 THEN duration_ms ELSE 0 END, row_id DESC);

-- 路由回放局部索引（精确匹配本地 detail_flags 拆分 + 历史未拆分行）
CREATE INDEX IF NOT EXISTS idx_requests_route_ts
  ON requests(ts DESC, row_id DESC)
  WHERE ((detail_flags & 32) <> 0 AND (detail_flags & 1) <> 0)
     OR ((detail_flags & 32) = 0 AND route IS NOT NULL);

CREATE INDEX IF NOT EXISTS idx_requests_route_model_ts
  ON requests(model COLLATE NOCASE, ts DESC, row_id DESC)
  WHERE ((detail_flags & 32) <> 0 AND (detail_flags & 1) <> 0)
     OR ((detail_flags & 32) = 0 AND route IS NOT NULL);

-- 重试与敏感词稀疏局部索引（匹配本地 detail_flags 位掩码）
CREATE INDEX IF NOT EXISTS idx_requests_retry_ts
  ON requests(ts DESC, row_id DESC)
  WHERE ((detail_flags & 32) <> 0 AND (detail_flags & 4) <> 0)
     OR ((detail_flags & 32) = 0
         AND (attempts > 1 OR (attempt_details <> '' AND attempt_details <> '[]')));

CREATE INDEX IF NOT EXISTS idx_requests_sensitive_ts
  ON requests(ts DESC, row_id DESC)
  WHERE ((detail_flags & 32) <> 0 AND (detail_flags & 2) <> 0)
     OR ((detail_flags & 32) = 0 AND sensitive_hits <> '' AND sensitive_hits <> '[]');
