ALTER TABLE tasks ADD COLUMN next_retry_at TIMESTAMPTZ;

CREATE INDEX idx_tasks_retrying_due ON tasks(next_retry_at) WHERE status = 'RETRYING';
