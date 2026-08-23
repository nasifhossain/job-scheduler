DROP INDEX IF EXISTS idx_tasks_retrying_due;
ALTER TABLE tasks DROP COLUMN IF EXISTS next_retry_at;
