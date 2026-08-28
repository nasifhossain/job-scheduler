package postgres

import "time"

type Job struct {
	ID          string
	Name        string
	Status      string
	SubmittedBy *string
	SubmittedAt time.Time
	CompletedAt *time.Time
	Spec        []byte
}

type Task struct {
	ID           string
	JobID        string
	TaskKey      string
	Command      string
	Status       string
	Priority     int16
	CPUMillis    int32
	MemoryMB     int32
	GPUUnits     int32
	TimeoutSec   int32
	MaxRetries   int32
	AttemptCount int32
	CreatedAt    time.Time
	NextRetryAt  *time.Time
	Image        *string
	BinaryURI    *string
	BinarySHA256 *string
	FileURI      *string
	Language     *string
	BuildLogURI  *string
	DependsOn    []string
}

type TaskAttempt struct {
	ID            string
	TaskID        string
	AttemptNo     int32
	WorkerID      *string
	StartedAt     *time.Time
	EndedAt       *time.Time
	ExitCode      *int32
	FailureReason *string
	LogURI        *string
}

// TaskInput is a single task as given at job-submission time.
type TaskInput struct {
	TaskKey      string
	Command      string
	DependsOn    []string
	Priority     int16
	CPUMillis    int32
	MemoryMB     int32
	GPUUnits     int32
	TimeoutSec   int32
	MaxRetries   int32
	Image        string
	BinaryURI    string
	BinarySHA256 string
	FileURI      string
	Language     string
}
