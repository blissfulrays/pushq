-- Long Retry-After cooldowns, temporary rate overrides and task expiry.
-- Every new column is NULL or has a constant default, so existing queues and
-- tasks keep today's behaviour and SQLite adds them without rewriting tables.

-- Retry-After settings (retry.*).
ALTER TABLE queues ADD COLUMN retry_max_cooldown_ms INTEGER NOT NULL DEFAULT 30000;
ALTER TABLE queues ADD COLUMN retry_after_uncounted INTEGER NOT NULL DEFAULT 0;
ALTER TABLE queues ADD COLUMN retry_max_retry_after_retries INTEGER NOT NULL DEFAULT 100;

-- Rate factor floor and override duration (rate_limits.*). NULL = default.
ALTER TABLE queues ADD COLUMN min_dispatches_per_second REAL;
ALTER TABLE queues ADD COLUMN min_dispatches_per_hour INTEGER;
ALTER TABLE queues ADD COLUMN rate_override_duration_ms INTEGER;

-- Runtime throttle state (never changed by an upsert).
ALTER TABLE queues ADD COLUMN cooldown_until INTEGER;
ALTER TABLE queues ADD COLUMN cooldown_started_at INTEGER;
ALTER TABLE queues ADD COLUMN cooldown_status INTEGER;
ALTER TABLE queues ADD COLUMN cooldown_task_id TEXT;
ALTER TABLE queues ADD COLUMN rate_override_per_second REAL;
ALTER TABLE queues ADD COLUMN rate_override_per_hour INTEGER;
ALTER TABLE queues ADD COLUMN rate_override_burst INTEGER;
ALTER TABLE queues ADD COLUMN rate_override_expires_at INTEGER;
ALTER TABLE queues ADD COLUMN rate_override_source TEXT;
ALTER TABLE queues ADD COLUMN rate_factor_applied_at INTEGER;
ALTER TABLE queues ADD COLUMN rate_factor_window_until INTEGER;

-- Task expiry. An expired task is stored as state 'failed' with end_reason
-- 'expired' (the API reports state "expired"), which avoids rebuilding the
-- table to change the state CHECK constraint.
ALTER TABLE tasks ADD COLUMN expires_at INTEGER;
ALTER TABLE tasks ADD COLUMN end_reason TEXT;
ALTER TABLE tasks ADD COLUMN retry_after_retries INTEGER NOT NULL DEFAULT 0;

CREATE INDEX tasks_expiry ON tasks (expires_at) WHERE state = 'pending' AND expires_at IS NOT NULL;
