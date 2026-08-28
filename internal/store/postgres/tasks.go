package postgres

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"

	"github.com/nasifhossain/job-scheduler/internal/retry"
)

const taskSelect = `
	SELECT t.id, t.job_id, t.task_key, t.command, t.status, t.priority,
	       t.cpu_millis, t.memory_mb, t.gpu_units, t.timeout_sec, t.max_retries,
	       t.attempt_count, t.created_at, t.next_retry_at, t.image,
	       t.binary_uri, t.binary_sha256, t.file_uri, t.language, t.build_log_uri,
	       COALESCE(array_agg(dep.task_key) FILTER (WHERE dep.task_key IS NOT NULL), '{}')
	FROM tasks t
	LEFT JOIN task_dependencies td ON td.task_id = t.id
	LEFT JOIN tasks dep ON dep.id = td.depends_on
`

func scanTaskRow(row interface {
	Scan(dest ...any) error
}, t *Task) error {
	return row.Scan(&t.ID, &t.JobID, &t.TaskKey, &t.Command, &t.Status, &t.Priority,
		&t.CPUMillis, &t.MemoryMB, &t.GPUUnits, &t.TimeoutSec, &t.MaxRetries,
		&t.AttemptCount, &t.CreatedAt, &t.NextRetryAt, &t.Image,
		&t.BinaryURI, &t.BinarySHA256, &t.FileURI, &t.Language, &t.BuildLogURI, &t.DependsOn)
}

func scanTask(row pgx.Row) (*Task, error) {
	var t Task
	err := scanTaskRow(row, &t)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	return &t, nil
}

// ListTasksByJob returns every task in a job, each with its dependency keys.
func (s *Store) ListTasksByJob(ctx context.Context, jobID string) ([]Task, error) {
	rows, err := s.Pool.Query(ctx, taskSelect+`
		WHERE t.job_id = $1
		GROUP BY t.id
		ORDER BY t.created_at
	`, jobID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var tasks []Task
	for rows.Next() {
		var t Task
		if err := scanTaskRow(rows, &t); err != nil {
			return nil, err
		}
		tasks = append(tasks, t)
	}
	return tasks, rows.Err()
}

// GetTaskByKey returns a single task within a job, identified by its user-facing key.
func (s *Store) GetTaskByKey(ctx context.Context, jobID, taskKey string) (*Task, error) {
	row := s.Pool.QueryRow(ctx, taskSelect+`
		WHERE t.job_id = $1 AND t.task_key = $2
		GROUP BY t.id
	`, jobID, taskKey)
	return scanTask(row)
}

// GetTaskByID returns a single task by its internal id.
func (s *Store) GetTaskByID(ctx context.Context, taskID string) (*Task, error) {
	row := s.Pool.QueryRow(ctx, taskSelect+`
		WHERE t.id = $1
		GROUP BY t.id
	`, taskID)
	return scanTask(row)
}

// ListReadyTasks returns every task currently READY, used to rebuild the
// Redis ready queue from durable state on scheduler startup.
func (s *Store) ListReadyTasks(ctx context.Context) ([]Task, error) {
	rows, err := s.Pool.Query(ctx, taskSelect+`
		WHERE t.status = 'READY'
		GROUP BY t.id
	`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var tasks []Task
	for rows.Next() {
		var t Task
		if err := scanTaskRow(rows, &t); err != nil {
			return nil, err
		}
		tasks = append(tasks, t)
	}
	return tasks, rows.Err()
}

// StartAttempt transitions a task to RUNNING and opens a new attempt row for
// it, returning the attempt number. Until Milestone 4 introduces leasing,
// "the current attempt" is simply the task's latest attempt_count.
func (s *Store) StartAttempt(ctx context.Context, taskID, workerID string) (int32, error) {
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(ctx)

	var attemptNo int32
	err = tx.QueryRow(ctx, `
		UPDATE tasks SET status = 'RUNNING', attempt_count = attempt_count + 1
		WHERE id = $1
		RETURNING attempt_count
	`, taskID).Scan(&attemptNo)
	if err != nil {
		return 0, fmt.Errorf("bump attempt: %w", err)
	}

	_, err = tx.Exec(ctx, `
		INSERT INTO task_attempts (task_id, attempt_no, worker_id)
		VALUES ($1, $2, $3)
	`, taskID, attemptNo, workerID)
	if err != nil {
		return 0, fmt.Errorf("insert attempt: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return 0, err
	}
	return attemptNo, nil
}

// MarkAttemptStarted records the moment the worker actually began executing
// the task's current attempt.
func (s *Store) MarkAttemptStarted(ctx context.Context, taskID string) error {
	_, err := s.Pool.Exec(ctx, `
		UPDATE task_attempts SET started_at = now()
		WHERE task_id = $1 AND attempt_no = (SELECT attempt_count FROM tasks WHERE id = $1)
	`, taskID)
	return err
}

// CompleteTaskSuccess closes out the current attempt as SUCCESS, propagates
// readiness to any children whose dependencies are now all satisfied, and
// closes out the job if this was its last outstanding task. It returns the
// newly-READY children so the caller can push them onto the ready queue.
func (s *Store) CompleteTaskSuccess(ctx context.Context, taskID string, exitCode int32, logURI string) ([]Task, error) {
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)

	var jobID string
	err = tx.QueryRow(ctx, `
		UPDATE tasks SET status = 'SUCCESS' WHERE id = $1 RETURNING job_id
	`, taskID).Scan(&jobID)
	if err != nil {
		return nil, fmt.Errorf("mark success: %w", err)
	}

	_, err = tx.Exec(ctx, `
		UPDATE task_attempts SET ended_at = now(), exit_code = $2, log_uri = NULLIF($3, '')
		WHERE task_id = $1 AND attempt_no = (SELECT attempt_count FROM tasks WHERE id = $1)
	`, taskID, exitCode, logURI)
	if err != nil {
		return nil, fmt.Errorf("close attempt: %w", err)
	}

	rows, err := tx.Query(ctx, `
		UPDATE tasks SET status = 'READY'
		WHERE status = 'PENDING'
		  AND id IN (SELECT task_id FROM task_dependencies WHERE depends_on = $1)
		  AND NOT EXISTS (
		      SELECT 1 FROM task_dependencies td
		      JOIN tasks dep ON dep.id = td.depends_on
		      WHERE td.task_id = tasks.id AND dep.status <> 'SUCCESS'
		  )
		RETURNING id, job_id, task_key, command, status, priority, cpu_millis, memory_mb, gpu_units, timeout_sec, max_retries, attempt_count, created_at
	`, taskID)
	if err != nil {
		return nil, fmt.Errorf("propagate readiness: %w", err)
	}
	var readyChildren []Task
	for rows.Next() {
		var t Task
		if err := rows.Scan(&t.ID, &t.JobID, &t.TaskKey, &t.Command, &t.Status, &t.Priority,
			&t.CPUMillis, &t.MemoryMB, &t.GPUUnits, &t.TimeoutSec, &t.MaxRetries,
			&t.AttemptCount, &t.CreatedAt); err != nil {
			rows.Close()
			return nil, err
		}
		readyChildren = append(readyChildren, t)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}

	if err := maybeCompleteJob(ctx, tx, jobID); err != nil {
		return nil, err
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return readyChildren, nil
}

// FailTask closes out the current attempt as failed. If retry budget
// remains, the task moves to RETRYING with an exponential-backoff
// next_retry_at instead of failing outright. Only once retries are
// exhausted does it become permanently FAILED, cascade-cancelling every
// non-terminal descendant since they can now never become runnable.
// permanent reports whether this call exhausted the task's retries.
func (s *Store) FailTask(ctx context.Context, taskID string, exitCode int32, reason string) (cancelled []string, permanent bool, err error) {
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return nil, false, err
	}
	defer tx.Rollback(ctx)

	var jobID string
	var attemptCount, maxRetries int32
	if err := tx.QueryRow(ctx, `
		SELECT job_id, attempt_count, max_retries FROM tasks WHERE id = $1
	`, taskID).Scan(&jobID, &attemptCount, &maxRetries); err != nil {
		return nil, false, fmt.Errorf("load task: %w", err)
	}

	if _, err := tx.Exec(ctx, `
		UPDATE task_attempts SET ended_at = now(), exit_code = $2, failure_reason = $3
		WHERE task_id = $1 AND attempt_no = (SELECT attempt_count FROM tasks WHERE id = $1)
	`, taskID, exitCode, reason); err != nil {
		return nil, false, fmt.Errorf("close attempt: %w", err)
	}

	if attemptCount < maxRetries {
		delay := retry.Backoff(attemptCount)
		if _, err := tx.Exec(ctx, `
			UPDATE tasks SET status = 'RETRYING', next_retry_at = now() + $2 WHERE id = $1
		`, taskID, delay); err != nil {
			return nil, false, fmt.Errorf("schedule retry: %w", err)
		}
		return nil, false, tx.Commit(ctx)
	}

	if _, err := tx.Exec(ctx, `UPDATE tasks SET status = 'FAILED' WHERE id = $1`, taskID); err != nil {
		return nil, false, fmt.Errorf("mark failed: %w", err)
	}

	rows, err := tx.Query(ctx, `
		WITH RECURSIVE descendants AS (
			SELECT task_id AS id FROM task_dependencies WHERE depends_on = $1
			UNION
			SELECT td.task_id FROM task_dependencies td JOIN descendants d ON td.depends_on = d.id
		)
		UPDATE tasks SET status = 'CANCELLED'
		WHERE id IN (SELECT id FROM descendants) AND status IN ('PENDING', 'READY')
		RETURNING id
	`, taskID)
	if err != nil {
		return nil, false, fmt.Errorf("cascade cancel: %w", err)
	}
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return nil, false, err
		}
		cancelled = append(cancelled, id)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, false, err
	}

	if err := maybeCompleteJob(ctx, tx, jobID); err != nil {
		return nil, false, err
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, false, err
	}
	return cancelled, true, nil
}

// maybeCompleteJob marks a job SUCCESS or FAILED once none of its tasks are
// still outstanding. Any FAILED task fails the whole job.
func maybeCompleteJob(ctx context.Context, tx pgx.Tx, jobID string) error {
	var outstanding, failed int
	if err := tx.QueryRow(ctx, `
		SELECT count(*) FILTER (WHERE status NOT IN ('SUCCESS', 'FAILED', 'CANCELLED')),
		       count(*) FILTER (WHERE status = 'FAILED')
		FROM tasks WHERE job_id = $1
	`, jobID).Scan(&outstanding, &failed); err != nil {
		return fmt.Errorf("check job completion: %w", err)
	}
	if outstanding > 0 {
		return nil
	}
	status := "SUCCESS"
	if failed > 0 {
		status = "FAILED"
	}
	if _, err := tx.Exec(ctx, `
		UPDATE jobs SET status = $2, completed_at = now() WHERE id = $1
	`, jobID, status); err != nil {
		return fmt.Errorf("complete job: %w", err)
	}
	return nil
}

// ListAttempts returns attempt history for a task, oldest first.
func (s *Store) ListAttempts(ctx context.Context, taskID string) ([]TaskAttempt, error) {
	rows, err := s.Pool.Query(ctx, `
		SELECT id, task_id, attempt_no, worker_id, started_at, ended_at, exit_code, failure_reason, log_uri
		FROM task_attempts
		WHERE task_id = $1
		ORDER BY attempt_no
	`, taskID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var attempts []TaskAttempt
	for rows.Next() {
		var a TaskAttempt
		if err := rows.Scan(&a.ID, &a.TaskID, &a.AttemptNo, &a.WorkerID, &a.StartedAt, &a.EndedAt, &a.ExitCode, &a.FailureReason, &a.LogURI); err != nil {
			return nil, err
		}
		attempts = append(attempts, a)
	}
	return attempts, rows.Err()
}
