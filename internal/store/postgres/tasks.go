package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
)

const taskSelect = `
	SELECT t.id, t.job_id, t.task_key, t.command, t.status, t.priority,
	       t.cpu_millis, t.memory_mb, t.gpu_units, t.timeout_sec, t.max_retries,
	       t.attempt_count, t.created_at,
	       COALESCE(array_agg(dep.task_key) FILTER (WHERE dep.task_key IS NOT NULL), '{}')
	FROM tasks t
	LEFT JOIN task_dependencies td ON td.task_id = t.id
	LEFT JOIN tasks dep ON dep.id = td.depends_on
`

func scanTask(row pgx.Row) (*Task, error) {
	var t Task
	err := row.Scan(&t.ID, &t.JobID, &t.TaskKey, &t.Command, &t.Status, &t.Priority,
		&t.CPUMillis, &t.MemoryMB, &t.GPUUnits, &t.TimeoutSec, &t.MaxRetries,
		&t.AttemptCount, &t.CreatedAt, &t.DependsOn)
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
		if err := rows.Scan(&t.ID, &t.JobID, &t.TaskKey, &t.Command, &t.Status, &t.Priority,
			&t.CPUMillis, &t.MemoryMB, &t.GPUUnits, &t.TimeoutSec, &t.MaxRetries,
			&t.AttemptCount, &t.CreatedAt, &t.DependsOn); err != nil {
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
