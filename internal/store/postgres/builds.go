package postgres

import (
	"context"
	"fmt"
	"log"
)

// ListBuildingTasks returns every task currently BUILDING, for the build
// lease sweeper to cross-check against live Redis lease keys. Unlike the
// execution path's RunningLease, no worker/builder id is carried here: a
// builder's in-flight bookkeeping lives only in the scheduler's in-memory
// registry and self-heals when its ClaimBuild stream reconnects, so
// recovery only needs to know which tasks are stuck.
func (s *Store) ListBuildingTasks(ctx context.Context) ([]string, error) {
	rows, err := s.Pool.Query(ctx, `SELECT id FROM tasks WHERE status = 'BUILDING'`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

// StartBuild transitions a task from AWAITING_BUILD to BUILDING once a
// builder has claimed it. Like StartAttempt, the Redis lease acquired
// immediately before this call is the single-owner gate, not a DB CAS.
func (s *Store) StartBuild(ctx context.Context, taskID string) error {
	_, err := s.Pool.Exec(ctx, `UPDATE tasks SET status = 'BUILDING' WHERE id = $1`, taskID)
	return err
}

// MarkBuildLost flips a BUILDING task whose lease expired (builder crashed
// or partitioned) back to AWAITING_BUILD so the build-dispatch loop retries
// it. Builds don't carry a retry budget/backoff the way execution attempts
// do: a lease expiring mid-build is infra flakiness, safe to retry
// immediately, whereas a bad source file surfaces via ReportBuildFailed
// instead and is terminal.
func (s *Store) MarkBuildLost(ctx context.Context, taskID string) error {
	_, err := s.Pool.Exec(ctx, `UPDATE tasks SET status = 'AWAITING_BUILD' WHERE id = $1 AND status = 'BUILDING'`, taskID)
	return err
}

// CompleteBuild records a successfully compiled artifact and transitions the
// task out of BUILDING into READY (if its dependencies are already
// satisfied) or PENDING (if not) — the same "no unmet deps" predicate
// CompleteTaskSuccess uses to decide a child's readiness, just applied to
// the task itself rather than propagated to children.
func (s *Store) CompleteBuild(ctx context.Context, taskID, binaryURI, binarySHA256, buildLogURI, image string) (ready bool, err error) {
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback(ctx)

	var status string
	err = tx.QueryRow(ctx, `
		UPDATE tasks SET
			binary_uri = $2,
			binary_sha256 = $3,
			build_log_uri = NULLIF($4, ''),
			image = NULLIF($5, ''),
			status = CASE
				WHEN NOT EXISTS (
					SELECT 1 FROM task_dependencies td
					JOIN tasks dep ON dep.id = td.depends_on
					WHERE td.task_id = tasks.id AND dep.status <> 'SUCCESS'
				) THEN 'READY'
				ELSE 'PENDING'
			END
		WHERE id = $1
		RETURNING status
	`, taskID, binaryURI, binarySHA256, buildLogURI, image).Scan(&status)
	if err != nil {
		return false, fmt.Errorf("complete build: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return false, err
	}
	return status == "READY", nil
}

// FailBuild marks a task permanently FAILED after its build could not
// produce a binary (e.g. a compile error). Unlike a run-time failure,
// there's no retry budget to fall back on — the source itself needs fixing
// and re-uploading, which is a new task submission, not a retried attempt.
// Cascades to non-terminal descendants exactly like FailTask's
// permanent-failure path. reason is logged, not persisted: build_log_uri
// (the compiler's actual output) is the durable record of why it failed —
// builds have no task_attempts row to hang a failure_reason column off of.
func (s *Store) FailBuild(ctx context.Context, taskID, reason, buildLogURI string) (cancelled []string, err error) {
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)

	var jobID string
	if err := tx.QueryRow(ctx, `
		UPDATE tasks SET status = 'FAILED', build_log_uri = NULLIF($2, '')
		WHERE id = $1
		RETURNING job_id
	`, taskID, buildLogURI).Scan(&jobID); err != nil {
		return nil, fmt.Errorf("mark build failed: %w", err)
	}
	log.Printf("build failed for task %s: %s", taskID, reason)

	rows, err := tx.Query(ctx, `
		WITH RECURSIVE descendants AS (
			SELECT task_id AS id FROM task_dependencies WHERE depends_on = $1
			UNION
			SELECT td.task_id FROM task_dependencies td JOIN descendants d ON td.depends_on = d.id
		)
		UPDATE tasks SET status = 'CANCELLED'
		WHERE id IN (SELECT id FROM descendants) AND status IN ('PENDING', 'READY', 'AWAITING_BUILD')
		RETURNING id
	`, taskID)
	if err != nil {
		return nil, fmt.Errorf("cascade cancel: %w", err)
	}
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return nil, err
		}
		cancelled = append(cancelled, id)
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
	return cancelled, nil
}

// ListTasksByStatus returns every task currently in the given status, with
// dependency keys included — used at scheduler startup to reconcile the
// Redis build-ready queue from Postgres, the same reasoning ListReadyTasks
// already applies to the execution-ready queue.
func (s *Store) ListTasksByStatus(ctx context.Context, status string) ([]Task, error) {
	rows, err := s.Pool.Query(ctx, taskSelect+`
		WHERE t.status = $1
		GROUP BY t.id
	`, status)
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
