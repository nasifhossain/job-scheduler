package postgres

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
)

var ErrNotFound = errors.New("not found")

// CreateJob persists a job and its tasks/dependencies in one transaction.
// Tasks with no dependencies start READY; everything else starts PENDING.
// It returns the created tasks so the caller can enqueue the READY ones.
func (s *Store) CreateJob(ctx context.Context, name string, submittedBy string, specJSON []byte, tasks []TaskInput) (string, []Task, error) {
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return "", nil, err
	}
	defer tx.Rollback(ctx)

	var jobID string
	var submittedByArg any
	if submittedBy != "" {
		submittedByArg = submittedBy
	}
	err = tx.QueryRow(ctx, `
		INSERT INTO jobs (name, status, submitted_by, spec)
		VALUES ($1, 'PENDING', $2, $3)
		RETURNING id
	`, name, submittedByArg, specJSON).Scan(&jobID)
	if err != nil {
		return "", nil, fmt.Errorf("insert job: %w", err)
	}

	taskIDs := make(map[string]string, len(tasks))
	created := make([]Task, len(tasks))
	for i, t := range tasks {
		var status string
		switch {
		case t.FileURI != "":
			// A build must complete before this task can be considered for
			// dependency-based readiness at all, regardless of whether its
			// declared dependencies are already satisfied.
			status = "AWAITING_BUILD"
		case len(t.DependsOn) == 0:
			status = "READY"
		default:
			status = "PENDING"
		}
		var imageArg, binaryURIArg, binarySHA256Arg, fileURIArg, languageArg any
		if t.Image != "" {
			imageArg = t.Image
		}
		if t.BinaryURI != "" {
			binaryURIArg = t.BinaryURI
		}
		if t.BinarySHA256 != "" {
			binarySHA256Arg = t.BinarySHA256
		}
		if t.FileURI != "" {
			fileURIArg = t.FileURI
		}
		if t.Language != "" {
			languageArg = t.Language
		}

		var taskID string
		err = tx.QueryRow(ctx, `
			INSERT INTO tasks (job_id, task_key, command, status, priority, cpu_millis, memory_mb, gpu_units, timeout_sec, max_retries, image, binary_uri, binary_sha256, file_uri, language)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15)
			RETURNING id
		`, jobID, t.TaskKey, t.Command, status, t.Priority, t.CPUMillis, t.MemoryMB, t.GPUUnits, t.TimeoutSec, t.MaxRetries, imageArg, binaryURIArg, binarySHA256Arg, fileURIArg, languageArg).Scan(&taskID)
		if err != nil {
			return "", nil, fmt.Errorf("insert task %q: %w", t.TaskKey, err)
		}
		taskIDs[t.TaskKey] = taskID
		var image, binaryURI, binarySHA256, fileURI, language *string
		if t.Image != "" {
			image = &t.Image
		}
		if t.BinaryURI != "" {
			binaryURI = &t.BinaryURI
		}
		if t.BinarySHA256 != "" {
			binarySHA256 = &t.BinarySHA256
		}
		if t.FileURI != "" {
			fileURI = &t.FileURI
		}
		if t.Language != "" {
			language = &t.Language
		}
		created[i] = Task{
			ID:           taskID,
			JobID:        jobID,
			TaskKey:      t.TaskKey,
			Command:      t.Command,
			Status:       status,
			Priority:     t.Priority,
			CPUMillis:    t.CPUMillis,
			MemoryMB:     t.MemoryMB,
			GPUUnits:     t.GPUUnits,
			TimeoutSec:   t.TimeoutSec,
			MaxRetries:   t.MaxRetries,
			Image:        image,
			BinaryURI:    binaryURI,
			BinarySHA256: binarySHA256,
			FileURI:      fileURI,
			Language:     language,
			DependsOn:    t.DependsOn,
		}
	}

	for _, t := range tasks {
		for _, dep := range t.DependsOn {
			_, err = tx.Exec(ctx, `
				INSERT INTO task_dependencies (task_id, depends_on) VALUES ($1, $2)
			`, taskIDs[t.TaskKey], taskIDs[dep])
			if err != nil {
				return "", nil, fmt.Errorf("insert dependency %q->%q: %w", t.TaskKey, dep, err)
			}
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return "", nil, err
	}
	return jobID, created, nil
}

func (s *Store) GetJob(ctx context.Context, jobID string) (*Job, error) {
	var j Job
	err := s.Pool.QueryRow(ctx, `
		SELECT id, name, status, submitted_by, submitted_at, completed_at, spec
		FROM jobs WHERE id = $1
	`, jobID).Scan(&j.ID, &j.Name, &j.Status, &j.SubmittedBy, &j.SubmittedAt, &j.CompletedAt, &j.Spec)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	return &j, nil
}

// ListJobs returns jobs optionally filtered by status, newest first.
func (s *Store) ListJobs(ctx context.Context, status string, limit, offset int) ([]Job, error) {
	var rows pgx.Rows
	var err error
	if status != "" {
		rows, err = s.Pool.Query(ctx, `
			SELECT id, name, status, submitted_by, submitted_at, completed_at, spec
			FROM jobs WHERE status = $1
			ORDER BY submitted_at DESC
			LIMIT $2 OFFSET $3
		`, status, limit, offset)
	} else {
		rows, err = s.Pool.Query(ctx, `
			SELECT id, name, status, submitted_by, submitted_at, completed_at, spec
			FROM jobs
			ORDER BY submitted_at DESC
			LIMIT $1 OFFSET $2
		`, limit, offset)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var jobs []Job
	for rows.Next() {
		var j Job
		if err := rows.Scan(&j.ID, &j.Name, &j.Status, &j.SubmittedBy, &j.SubmittedAt, &j.CompletedAt, &j.Spec); err != nil {
			return nil, err
		}
		jobs = append(jobs, j)
	}
	return jobs, rows.Err()
}

// TaskStatusCounts returns a status -> count map for a job's tasks.
func (s *Store) TaskStatusCounts(ctx context.Context, jobID string) (map[string]int, error) {
	rows, err := s.Pool.Query(ctx, `
		SELECT status, count(*) FROM tasks WHERE job_id = $1 GROUP BY status
	`, jobID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	counts := map[string]int{}
	for rows.Next() {
		var status string
		var n int
		if err := rows.Scan(&status, &n); err != nil {
			return nil, err
		}
		counts[status] = n
	}
	return counts, rows.Err()
}
