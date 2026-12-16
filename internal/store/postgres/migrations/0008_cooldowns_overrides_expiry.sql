-- Long Retry-After cooldowns, temporary rate overrides and task expiry.
-- Every new column is NULL or has a constant default, so existing queues and
-- tasks keep today's behaviour and Postgres adds them without a table rewrite.

-- Retry-After settings (retry.*).
ALTER TABLE queues ADD COLUMN retry_max_cooldown_ms BIGINT NOT NULL DEFAULT 30000;
ALTER TABLE queues ADD COLUMN retry_after_uncounted BOOLEAN NOT NULL DEFAULT FALSE;
ALTER TABLE queues ADD COLUMN retry_max_retry_after_retries INT NOT NULL DEFAULT 100;

-- Rate factor floor and override duration (rate_limits.*). NULL = default.
ALTER TABLE queues ADD COLUMN min_dispatches_per_second DOUBLE PRECISION;
ALTER TABLE queues ADD COLUMN min_dispatches_per_hour INT;
ALTER TABLE queues ADD COLUMN rate_override_duration_ms BIGINT;

-- Runtime throttle state (never changed by an upsert).
ALTER TABLE queues ADD COLUMN cooldown_until TIMESTAMPTZ;
ALTER TABLE queues ADD COLUMN cooldown_started_at TIMESTAMPTZ;
ALTER TABLE queues ADD COLUMN cooldown_status INT;
ALTER TABLE queues ADD COLUMN cooldown_task_id TEXT;
ALTER TABLE queues ADD COLUMN rate_override_per_second DOUBLE PRECISION;
ALTER TABLE queues ADD COLUMN rate_override_per_hour INT;
ALTER TABLE queues ADD COLUMN rate_override_burst INT;
ALTER TABLE queues ADD COLUMN rate_override_expires_at TIMESTAMPTZ;
ALTER TABLE queues ADD COLUMN rate_override_source TEXT;
ALTER TABLE queues ADD COLUMN rate_factor_applied_at TIMESTAMPTZ;
ALTER TABLE queues ADD COLUMN rate_factor_window_until TIMESTAMPTZ;

-- Task expiry. An expired task is stored as state 'failed' with end_reason
-- 'expired' (the API reports state "expired"), so the state CHECK constraint
-- and the retention cleanup stay as they are.
ALTER TABLE tasks ADD COLUMN expires_at TIMESTAMPTZ;
ALTER TABLE tasks ADD COLUMN end_reason TEXT;
ALTER TABLE tasks ADD COLUMN retry_after_retries INT NOT NULL DEFAULT 0;

-- Building this partial index reads the whole tasks table once while holding
-- a lock that blocks writes; it stores almost nothing (no task has an expiry
-- yet), but on a very large table expect a short write pause during migrate.
CREATE INDEX tasks_expiry ON tasks (expires_at) WHERE state = 'pending' AND expires_at IS NOT NULL;
