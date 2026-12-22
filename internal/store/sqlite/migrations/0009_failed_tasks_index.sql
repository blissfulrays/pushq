-- Lists failed and expired tasks across queues, newest finish first
-- (GET /v1/tasks and GET /v1/tasks:failures).
CREATE INDEX tasks_failed ON tasks (finished_at DESC, id DESC) WHERE state = 'failed';
