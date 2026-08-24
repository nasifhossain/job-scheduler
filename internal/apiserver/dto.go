package apiserver

import (
	"time"

	"github.com/nasifhossain/job-scheduler/internal/store/postgres"
)

// --- job submission request ---

type createJobRequest struct {
	Name        string            `json:"name"`
	SubmittedBy string            `json:"submitted_by"`
	Tasks       []createTaskInput `json:"tasks"`
}

type createTaskInput struct {
	TaskKey    string   `json:"task_key"`
	Command    string   `json:"command"`
	DependsOn  []string `json:"depends_on"`
	Priority   int16    `json:"priority"`
	CPUMillis  int32    `json:"cpu_millis"`
	MemoryMB   int32    `json:"memory_mb"`
	GPUUnits   int32    `json:"gpu_units"`
	TimeoutSec int32    `json:"timeout_sec"`
	MaxRetries int32    `json:"max_retries"`
	// Image is the Docker image the command runs in. Optional — empty means
	// the worker falls back to its own configured default image.
	Image string `json:"image"`
}

// --- responses ---

type jobResponse struct {
	ID          string     `json:"id"`
	Name        string     `json:"name"`
	Status      string     `json:"status"`
	SubmittedBy *string    `json:"submitted_by,omitempty"`
	SubmittedAt time.Time  `json:"submitted_at"`
	CompletedAt *time.Time `json:"completed_at,omitempty"`
}

func toJobResponse(j *postgres.Job) jobResponse {
	return jobResponse{
		ID:          j.ID,
		Name:        j.Name,
		Status:      j.Status,
		SubmittedBy: j.SubmittedBy,
		SubmittedAt: j.SubmittedAt,
		CompletedAt: j.CompletedAt,
	}
}

type jobDetailResponse struct {
	jobResponse
	TotalTasks  int            `json:"total_tasks"`
	TaskSummary map[string]int `json:"task_summary"`
}

type taskResponse struct {
	ID           string     `json:"id"`
	TaskKey      string     `json:"task_key"`
	Command      string     `json:"command"`
	Status       string     `json:"status"`
	Priority     int16      `json:"priority"`
	CPUMillis    int32      `json:"cpu_millis"`
	MemoryMB     int32      `json:"memory_mb"`
	GPUUnits     int32      `json:"gpu_units"`
	TimeoutSec   int32      `json:"timeout_sec"`
	MaxRetries   int32      `json:"max_retries"`
	AttemptCount int32      `json:"attempt_count"`
	CreatedAt    time.Time  `json:"created_at"`
	NextRetryAt  *time.Time `json:"next_retry_at,omitempty"`
	Image        *string    `json:"image,omitempty"`
	DependsOn    []string   `json:"depends_on"`
}

func toTaskResponse(t *postgres.Task) taskResponse {
	dependsOn := t.DependsOn
	if dependsOn == nil {
		dependsOn = []string{}
	}
	return taskResponse{
		ID:           t.ID,
		TaskKey:      t.TaskKey,
		Command:      t.Command,
		Status:       t.Status,
		Priority:     t.Priority,
		CPUMillis:    t.CPUMillis,
		MemoryMB:     t.MemoryMB,
		GPUUnits:     t.GPUUnits,
		TimeoutSec:   t.TimeoutSec,
		MaxRetries:   t.MaxRetries,
		AttemptCount: t.AttemptCount,
		CreatedAt:    t.CreatedAt,
		NextRetryAt:  t.NextRetryAt,
		Image:        t.Image,
		DependsOn:    dependsOn,
	}
}

type taskDetailResponse struct {
	taskResponse
	Attempts []attemptResponse `json:"attempts"`
}

type attemptResponse struct {
	ID            string     `json:"id"`
	AttemptNo     int32      `json:"attempt_no"`
	WorkerID      *string    `json:"worker_id,omitempty"`
	StartedAt     *time.Time `json:"started_at,omitempty"`
	EndedAt       *time.Time `json:"ended_at,omitempty"`
	ExitCode      *int32     `json:"exit_code,omitempty"`
	FailureReason *string    `json:"failure_reason,omitempty"`
	LogURI        *string    `json:"log_uri,omitempty"`
}

func toAttemptResponse(a *postgres.TaskAttempt) attemptResponse {
	return attemptResponse{
		ID:            a.ID,
		AttemptNo:     a.AttemptNo,
		WorkerID:      a.WorkerID,
		StartedAt:     a.StartedAt,
		EndedAt:       a.EndedAt,
		ExitCode:      a.ExitCode,
		FailureReason: a.FailureReason,
		LogURI:        a.LogURI,
	}
}
