// concurrencytest submits a "heavy" job — many independent, resource-light
// tasks with no dependencies among them — and measures how much real
// concurrency the cluster actually achieved: per-worker task counts, the
// maximum number of attempts observed running at the same instant (via a
// sweep over each attempt's [started_at, ended_at) interval), and the
// speedup versus running everything sequentially. It also flags any
// "lease expired" failures explicitly, since that's the signature of a
// worker being sent more concurrent work than it can actually execute at
// once (see cmd/worker/main.go's single-threaded receive loop).
//
// Like cmd/exectest, this only talks to the REST API — nothing here starts
// or drives execution itself.
package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"
)

type taskInput struct {
	TaskKey    string `json:"task_key"`
	Command    string `json:"command"`
	Priority   int16  `json:"priority"`
	CPUMillis  int32  `json:"cpu_millis"`
	MemoryMB   int32  `json:"memory_mb"`
	GPUUnits   int32  `json:"gpu_units"`
	TimeoutSec int32  `json:"timeout_sec"`
	MaxRetries int32  `json:"max_retries"`
	Image      string `json:"image,omitempty"`
}

type createJobRequest struct {
	Name        string      `json:"name"`
	SubmittedBy string      `json:"submitted_by"`
	Tasks       []taskInput `json:"tasks"`
}

type jobResponse struct {
	ID          string     `json:"id"`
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
	TaskKey string `json:"task_key"`
	Status  string `json:"status"`
}

type attemptResponse struct {
	AttemptNo     int32      `json:"attempt_no"`
	WorkerID      *string    `json:"worker_id,omitempty"`
	StartedAt     *time.Time `json:"started_at,omitempty"`
	EndedAt       *time.Time `json:"ended_at,omitempty"`
	ExitCode      *int32     `json:"exit_code,omitempty"`
	FailureReason *string    `json:"failure_reason,omitempty"`
}

var (
	apiURL     = envOr("API_URL", "http://localhost:3000")
	image      = envOr("CONCURRENCYTEST_IMAGE", "alpine:3.20")
	taskCount  = envInt("CONCURRENCYTEST_TASKS", 20)
	sleepSec   = envInt("CONCURRENCYTEST_SLEEP_SEC", 5)
	cpuMillis  = envInt("CONCURRENCYTEST_CPU_MILLIS", 250)
	memoryMB   = envInt("CONCURRENCYTEST_MEMORY_MB", 128)
	maxRetries = envInt("CONCURRENCYTEST_MAX_RETRIES", 2)
	pollEvery  = 2 * time.Second
	overallCap = 5 * time.Minute
)

func main() {
	log.Printf("submitting %d independent tasks (image=%s, ~%ds each) against %s ...", taskCount, image, sleepSec, apiURL)

	jobID := submitJob()
	log.Printf("OK: job submitted -> job_id=%s", jobID)

	job := waitForCompletion(jobID)
	log.Printf("job reached terminal status: %s", job.Status)

	analyze(jobID, job)
}

func submitJob() string {
	tasks := make([]taskInput, taskCount)
	for i := range tasks {
		key := fmt.Sprintf("T%03d", i)
		tasks[i] = taskInput{
			TaskKey:    key,
			Command:    fmt.Sprintf("echo start %s && sleep %d && echo done %s", key, sleepSec, key),
			CPUMillis:  int32(cpuMillis),
			MemoryMB:   int32(memoryMB),
			TimeoutSec: int32(sleepSec) + 30,
			MaxRetries: int32(maxRetries),
			Image:      image,
		}
	}

	req := createJobRequest{
		Name:        "concurrency stress test",
		SubmittedBy: "concurrencytest",
		Tasks:       tasks,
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

func waitForCompletion(jobID string) jobDetailResponse {
	deadline := time.Now().Add(overallCap)
	for {
		job := getJob(jobID)
		log.Printf("status=%s summary=%v", job.Status, job.TaskSummary)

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

// interval is one attempt's [start, end) execution window, tagged with the
// worker that ran it — the unit the concurrency sweep operates over.
type interval struct {
	start, end time.Time
	workerID   string
	taskKey    string
	failed     bool
	leaseIssue bool
}

func analyze(jobID string, job jobDetailResponse) {
	resp, err := http.Get(apiURL + "/jobs/" + jobID + "/tasks")
	if err != nil {
		log.Fatalf("FAIL: GET /jobs/%s/tasks: %v", jobID, err)
	}
	defer resp.Body.Close()
	var tasks []taskResponse
	if err := json.NewDecoder(resp.Body).Decode(&tasks); err != nil {
		log.Fatalf("FAIL: decode tasks: %v", err)
	}

	var intervals []interval
	leaseFailures := 0
	perWorker := map[string]int{}

	for _, t := range tasks {
		attempts := getAttempts(jobID, t.TaskKey)
		for _, a := range attempts {
			iv := interval{taskKey: t.TaskKey, failed: a.ExitCode == nil || *a.ExitCode != 0}
			if a.WorkerID != nil {
				iv.workerID = *a.WorkerID
				perWorker[iv.workerID]++
			}
			if a.StartedAt != nil {
				iv.start = *a.StartedAt
			}
			if a.EndedAt != nil {
				iv.end = *a.EndedAt
			}
			if a.FailureReason != nil && strings.Contains(*a.FailureReason, "lease expired") {
				iv.leaseIssue = true
				leaseFailures++
			}
			if !iv.start.IsZero() && !iv.end.IsZero() {
				intervals = append(intervals, iv)
			}
		}
	}

	maxConcurrent := sweepMaxOverlap(intervals)

	var totalRunTime time.Duration
	for _, iv := range intervals {
		totalRunTime += iv.end.Sub(iv.start)
	}
	var wallClock time.Duration
	if job.CompletedAt != nil {
		wallClock = job.CompletedAt.Sub(job.SubmittedAt)
	}

	fmt.Println()
	fmt.Println("=== concurrency report ===")
	fmt.Printf("job status:              %s (%v)\n", job.Status, job.TaskSummary)
	fmt.Printf("tasks submitted:         %d\n", taskCount)
	fmt.Printf("wall-clock time:         %s\n", wallClock.Round(time.Millisecond))
	fmt.Printf("sum of attempt runtimes: %s\n", totalRunTime.Round(time.Millisecond))
	if wallClock > 0 {
		fmt.Printf("speedup vs sequential:   %.2fx\n", float64(totalRunTime)/float64(wallClock))
	}
	fmt.Printf("max concurrent attempts: %d\n", maxConcurrent)
	fmt.Printf("distinct workers used:   %d\n", len(perWorker))
	for w, n := range perWorker {
		fmt.Printf("  worker %s: %d attempt(s)\n", short(w), n)
	}
	if leaseFailures > 0 {
		fmt.Printf("\n⚠ %d attempt(s) failed with \"lease expired\" — worker was sent more concurrent\n", leaseFailures)
		fmt.Println("  work than it could execute in time. See cmd/worker/main.go's serial receive loop.")
	}
	fmt.Println()
}

func getAttempts(jobID, taskKey string) []attemptResponse {
	resp, err := http.Get(apiURL + "/jobs/" + jobID + "/tasks/" + taskKey + "/attempts")
	if err != nil {
		log.Fatalf("FAIL: GET attempts for %s: %v", taskKey, err)
	}
	defer resp.Body.Close()
	var attempts []attemptResponse
	if err := json.NewDecoder(resp.Body).Decode(&attempts); err != nil {
		log.Fatalf("FAIL: decode attempts for %s: %v", taskKey, err)
	}
	return attempts
}

// sweepMaxOverlap returns the maximum number of intervals active at any
// single instant: a classic start/end event sweep, O(n log n).
func sweepMaxOverlap(intervals []interval) int {
	type event struct {
		t     time.Time
		delta int
	}
	events := make([]event, 0, len(intervals)*2)
	for _, iv := range intervals {
		events = append(events, event{iv.start, 1}, event{iv.end, -1})
	}
	sort.Slice(events, func(i, j int) bool {
		if events[i].t.Equal(events[j].t) {
			return events[i].delta > events[j].delta // process starts before ends at the same instant
		}
		return events[i].t.Before(events[j].t)
	})

	cur, max := 0, 0
	for _, e := range events {
		cur += e.delta
		if cur > max {
			max = cur
		}
	}
	return max
}

func short(id string) string {
	if len(id) > 8 {
		return id[:8]
	}
	return id
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func envInt(key string, fallback int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return fallback
}
