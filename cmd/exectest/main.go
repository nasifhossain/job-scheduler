// exectest exercises real task execution end to end through the REST API:
// submit a small DAG (A -> B, C -> D, mirroring the spec's canonical ML
// pipeline example), poll until the job reaches a terminal state, then print
// each task's final status and attempt history (worker, exit code, log_uri,
// failure_reason). Unlike cmd/conntest, which only checks gRPC wiring, this
// requires the scheduler, at least one worker, and Postgres/Redis to all be
// up and actually dispatching and running tasks — a real submission goes
// through apiserver, gets picked up by the scheduler's dispatch loop, and
// runs on whichever worker has capacity.
package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"time"
)

type taskInput struct {
	TaskKey    string   `json:"task_key"`
	Command    string   `json:"command"`
	DependsOn  []string `json:"depends_on,omitempty"`
	Priority   int16    `json:"priority"`
	CPUMillis  int32    `json:"cpu_millis"`
	MemoryMB   int32    `json:"memory_mb"`
	GPUUnits   int32    `json:"gpu_units"`
	TimeoutSec int32    `json:"timeout_sec"`
	MaxRetries int32    `json:"max_retries"`
	Image      string   `json:"image,omitempty"`
}

type createJobRequest struct {
	Name        string      `json:"name"`
	SubmittedBy string      `json:"submitted_by"`
	Tasks       []taskInput `json:"tasks"`
}

type jobResponse struct {
	ID          string     `json:"id"`
	Name        string     `json:"name"`
	Status      string     `json:"status"`
	SubmittedAt time.Time  `json:"submitted_at"`
	CompletedAt *time.Time `json:"completed_at,omitempty"`
}

type jobDetailResponse struct {
	jobResponse
	TotalTasks  int            `json:"total_tasks"`
	TaskSummary map[string]int `json:"task_summary"`
}

type taskResponse struct {
	TaskKey      string   `json:"task_key"`
	Status       string   `json:"status"`
	AttemptCount int32    `json:"attempt_count"`
	DependsOn    []string `json:"depends_on"`
}

type attemptResponse struct {
	AttemptNo     int32   `json:"attempt_no"`
	WorkerID      *string `json:"worker_id,omitempty"`
	ExitCode      *int32  `json:"exit_code,omitempty"`
	FailureReason *string `json:"failure_reason,omitempty"`
	LogURI        *string `json:"log_uri,omitempty"`
}

var (
	apiURL     = envOr("API_URL", "http://localhost:3000")
	image      = envOr("EXECTEST_IMAGE", "alpine:3.20")
	pollEvery  = 2 * time.Second
	overallCap = 2 * time.Minute
)

func main() {
	log.Printf("submitting job against %s ...", apiURL)

	jobID := submitJob()
	log.Printf("OK: job submitted -> job_id=%s", jobID)

	job := waitForCompletion(jobID)
	log.Printf("job reached terminal status: %s", job.Status)

	printTasks(jobID)

	if job.Status != "SUCCESS" {
		log.Fatalf("FAIL: job did not succeed (status=%s)", job.Status)
	}
	log.Printf("SUCCESS: job %s completed, all tasks ran to completion", jobID)
}

// submitJob posts the canonical A -> {B, C} -> D pipeline from the spec,
// using plain shell commands so it runs anywhere without external data —
// the point here is exercising dispatch, containerized execution, and
// dependency propagation, not the commands themselves.
func submitJob() string {
	req := createJobRequest{
		Name:        "exectest pipeline",
		SubmittedBy: "exectest",
		Tasks: []taskInput{
			{
				TaskKey: "A", Command: "echo 'downloading dataset' && sleep 1",
				CPUMillis: 250, MemoryMB: 128, TimeoutSec: 30, MaxRetries: 1, Image: image,
			},
			{
				TaskKey: "B", Command: "echo 'preprocessing' && sleep 1", DependsOn: []string{"A"},
				CPUMillis: 250, MemoryMB: 128, TimeoutSec: 30, MaxRetries: 1, Image: image,
			},
			{
				TaskKey: "C", Command: "echo 'generating metadata' && sleep 1", DependsOn: []string{"A"},
				CPUMillis: 250, MemoryMB: 128, TimeoutSec: 30, MaxRetries: 1, Image: image,
			},
			{
				TaskKey: "D", Command: "echo 'training model' && sleep 1", DependsOn: []string{"B", "C"},
				CPUMillis: 250, MemoryMB: 128, TimeoutSec: 30, MaxRetries: 1, Image: image,
			},
		},
	}

	body, err := json.Marshal(req)
	if err != nil {
		log.Fatalf("FAIL: marshal request: %v", err)
	}

	resp, err := http.Post(apiURL+"/jobs", "application/json", bytes.NewReader(body))
	if err != nil {
		log.Fatalf("FAIL: POST /jobs: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusCreated {
		log.Fatalf("FAIL: POST /jobs returned %s", resp.Status)
	}

	var job jobResponse
	if err := json.NewDecoder(resp.Body).Decode(&job); err != nil {
		log.Fatalf("FAIL: decode job response: %v", err)
	}
	return job.ID
}

// waitForCompletion polls GET /jobs/{id} until the job leaves
// PENDING/RUNNING, or overallCap elapses.
func waitForCompletion(jobID string) jobDetailResponse {
	deadline := time.Now().Add(overallCap)
	for {
		job := getJob(jobID)
		log.Printf("status=%s total_tasks=%d summary=%v", job.Status, job.TotalTasks, job.TaskSummary)

		switch job.Status {
		case "SUCCESS", "FAILED", "CANCELLED":
			return job
		}

		if time.Now().After(deadline) {
			log.Fatalf("FAIL: job did not reach a terminal state within %s (last status=%s)", overallCap, job.Status)
		}
		time.Sleep(pollEvery)
	}
}

func getJob(jobID string) jobDetailResponse {
	resp, err := http.Get(apiURL + "/jobs/" + jobID)
	if err != nil {
		log.Fatalf("FAIL: GET /jobs/%s: %v", jobID, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		log.Fatalf("FAIL: GET /jobs/%s returned %s", jobID, resp.Status)
	}
	var job jobDetailResponse
	if err := json.NewDecoder(resp.Body).Decode(&job); err != nil {
		log.Fatalf("FAIL: decode job detail: %v", err)
	}
	return job
}

// printTasks fetches and prints every task's final status plus its full
// attempt history, so retries, worker attribution, and log_uri are all
// visible in one run.
func printTasks(jobID string) {
	resp, err := http.Get(apiURL + "/jobs/" + jobID + "/tasks")
	if err != nil {
		log.Fatalf("FAIL: GET /jobs/%s/tasks: %v", jobID, err)
	}
	defer resp.Body.Close()
	var tasks []taskResponse
	if err := json.NewDecoder(resp.Body).Decode(&tasks); err != nil {
		log.Fatalf("FAIL: decode tasks: %v", err)
	}

	for _, t := range tasks {
		fmt.Printf("\n[%s] status=%s attempts=%d depends_on=%v\n", t.TaskKey, t.Status, t.AttemptCount, t.DependsOn)
		printAttempts(jobID, t.TaskKey)
	}
}

func printAttempts(jobID, taskKey string) {
	resp, err := http.Get(apiURL + "/jobs/" + jobID + "/tasks/" + taskKey + "/attempts")
	if err != nil {
		log.Fatalf("FAIL: GET attempts for %s: %v", taskKey, err)
	}
	defer resp.Body.Close()
	var attempts []attemptResponse
	if err := json.NewDecoder(resp.Body).Decode(&attempts); err != nil {
		log.Fatalf("FAIL: decode attempts for %s: %v", taskKey, err)
	}

	for _, a := range attempts {
		worker := "-"
		if a.WorkerID != nil {
			worker = *a.WorkerID
		}
		exit := "-"
		if a.ExitCode != nil {
			exit = fmt.Sprintf("%d", *a.ExitCode)
		}
		logURI := "-"
		if a.LogURI != nil {
			logURI = *a.LogURI
		}
		fmt.Printf("  attempt %d: worker=%s exit_code=%s log_uri=%s", a.AttemptNo, worker, exit, logURI)
		if a.FailureReason != nil {
			fmt.Printf(" failure_reason=%q", *a.FailureReason)
		}
		fmt.Println()
	}
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
