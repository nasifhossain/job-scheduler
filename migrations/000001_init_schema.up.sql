CREATE EXTENSION IF NOT EXISTS pgcrypto;

CREATE TABLE workers (
    id                 UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    hostname           TEXT NOT NULL,
    cpu_millis_total   INT NOT NULL,
    memory_mb_total    INT NOT NULL,
    gpu_units_total    INT NOT NULL DEFAULT 0,
    status             TEXT NOT NULL DEFAULT 'ACTIVE',
    registered_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_heartbeat     TIMESTAMPTZ
);

CREATE TABLE jobs (
    id            UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name          TEXT NOT NULL,
    status        TEXT NOT NULL DEFAULT 'PENDING',
    submitted_by  TEXT,
    submitted_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    completed_at  TIMESTAMPTZ,
    spec          JSONB NOT NULL
);

CREATE TABLE tasks (
    id            UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    job_id        UUID NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    task_key      TEXT NOT NULL,
    command       TEXT NOT NULL,
    status        TEXT NOT NULL DEFAULT 'PENDING',
    priority      SMALLINT NOT NULL DEFAULT 50,
    cpu_millis    INT NOT NULL,
    memory_mb     INT NOT NULL,
    gpu_units     INT NOT NULL DEFAULT 0,
    timeout_sec   INT NOT NULL,
    max_retries   INT NOT NULL DEFAULT 3,
    attempt_count INT NOT NULL DEFAULT 0,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (job_id, task_key)
);

CREATE TABLE task_dependencies (
    task_id       UUID NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
    depends_on    UUID NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
    PRIMARY KEY (task_id, depends_on)
);

CREATE TABLE task_attempts (
    id             UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    task_id        UUID NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
    attempt_no     INT NOT NULL,
    worker_id      UUID REFERENCES workers(id),
    started_at     TIMESTAMPTZ,
    ended_at       TIMESTAMPTZ,
    exit_code      INT,
    failure_reason TEXT,
    log_uri        TEXT,
    UNIQUE (task_id, attempt_no)
);

CREATE INDEX idx_tasks_job_status ON tasks(job_id, status);
CREATE INDEX idx_attempts_task ON task_attempts(task_id);
CREATE INDEX idx_task_dependencies_depends_on ON task_dependencies(depends_on);
