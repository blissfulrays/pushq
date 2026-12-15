-- Hourly rate limit. NULL = per-second mode. When set, max_dispatches_per_second
-- holds the derived rate (max_dispatches_per_hour / 3600) and max_burst_size
-- stays NULL (auto), so the scheduler needs no change.
ALTER TABLE queues ADD COLUMN max_dispatches_per_hour INTEGER;
