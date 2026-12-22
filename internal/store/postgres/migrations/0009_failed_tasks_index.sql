-- Lists failed and expired tasks across queues, newest finish first
-- (GET /v1/tasks and GET /v1/tasks:failures).
--
-- Building it reads the whole tasks table once while holding a lock that
-- blocks writes; the index itself is small (failed tasks only), but on a
-- large table expect a short write pause during migrate.
CREATE INDEX tasks_failed ON tasks (finished_at DESC, id DESC) WHERE state = 'failed';
