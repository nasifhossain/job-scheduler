package postgres

import (
	"context"
	"fmt"

	"github.com/nasifhossain/job-scheduler/internal/retry"
)

// ListRunningTasks returns every task currently RUNNING, for the lease
// sweeper to cross-check against live Redis lease keys.
func (s *Store) ListRunningTasks(ctx context.Context) ([]Task, error) {
	rows, err := s.Pool.Query(ctx, taskSelect+`
		WHERE t.status = 'RUNNING'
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

// MarkTaskLost closes out a RUNNING task's current attempt as lease-expired.
// If retry budget remains it moves to RETRYING with an exponential-backoff
// next_retry_at, same as any other failure; otherwise it's permanently
// FAILED and non-terminal descendants are cascade-cancelled.
func (s *Store) MarkTaskLost(ctx context.Context, taskID string) (retrying bool, err error) {
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback(ctx)

	var jobID string
	var attemptCount, maxRetries int32
	if err := tx.QueryRow(ctx, `
		SELECT job_id, attempt_count, max_retries FROM tasks WHERE id = $1 AND status = 'RUNNING'
	`, taskID).Scan(&jobID, &attemptCount, &maxRetries); err != nil {
		return false, fmt.Errorf("load task: %w", err)
	}

	if _, err := tx.Exec(ctx, `
		UPDATE task_attempts SET ended_at = now(), failure_reason = 'lease expired: worker stopped renewing'
		WHERE task_id = $1 AND attempt_no = (SELECT attempt_count FROM tasks WHERE id = $1)
	`, taskID); err != nil {
		return false, fmt.Errorf("close attempt: %w", err)
	}

	if attemptCount < maxRetries {
		delay := retry.Backoff(attemptCount)
		if _, err := tx.Exec(ctx, `
			UPDATE tasks SET status = 'RETRYING', next_retry_at = now() + $2 WHERE id = $1
		`, taskID, delay); err != nil {
			return false, fmt.Errorf("schedule retry: %w", err)
		}
		return true, tx.Commit(ctx)
	}

	if _, err := tx.Exec(ctx, `UPDATE tasks SET status = 'FAILED' WHERE id = $1`, taskID); err != nil {
		return false, fmt.Errorf("fail task: %w", err)
	}
	if _, err := tx.Exec(ctx, `
		WITH RECURSIVE descendants AS (
			SELECT task_id AS id FROM task_dependencies WHERE depends_on = $1
			UNION
			SELECT td.task_id FROM task_dependencies td JOIN descendants d ON td.depends_on = d.id
		)
		UPDATE tasks SET status = 'CANCELLED'
		WHERE id IN (SELECT id FROM descendants) AND status IN ('PENDING', 'READY')
	`, taskID); err != nil {
		return false, fmt.Errorf("cascade cancel: %w", err)
	}
	if err := maybeCompleteJob(ctx, tx, jobID); err != nil {
		return false, err
	}

	return false, tx.Commit(ctx)
}

// PromoteDueRetries flips every RETRYING task whose backoff has elapsed back
// to READY, returning them so the caller can push them onto the ready queue.
func (s *Store) PromoteDueRetries(ctx context.Context) ([]Task, error) {
	rows, err := s.Pool.Query(ctx, `
		WITH promoted AS (
			UPDATE tasks SET status = 'READY', next_retry_at = NULL
			WHERE status = 'RETRYING' AND next_retry_at <= now()
			RETURNING id
		)
		`+taskSelect+`
		WHERE t.id IN (SELECT id FROM promoted)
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
