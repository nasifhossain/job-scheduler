// Command loadtest submits a batch of jobs concurrently and reports
// scheduler-level metrics computed from data the schema already tracks —
// no new instrumentation needed: job/task completion latency percentiles,
// throughput, retry rate, and failure rate.
//
// Every task is a plain `command` (a fast "echo") on purpose: file_uri and
// binary_uri tasks have a completely different latency profile dominated by
// compile time or a one-off checksum-verified fetch, which would swamp the
// dispatch/execution numbers this is trying to isolate. Point this at an
// already-running local stack (e.g. one started with deploy/run-all.sh):
//
//	go run ./cmd/loadtest
//	LOADTEST_JOBS=200 LOADTEST_TASKS_PER_JOB=3 go run ./cmd/loadtest
package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"os"
	"sort"
	"strconv"
	"sync"
	"time"
)

const apiBase = "http://localhost:3000"

type jobResult struct {
	jobID   string
	err     error
	status  string
	latency time.Duration
	tasks   []taskSummary
}

type taskSummary struct {
	taskKey      string
	status       string
	attemptCount int32
}

func main() {
	numJobs := envInt("LOADTEST_JOBS", 50)
	tasksPerJob := envInt("LOADTEST_TASKS_PER_JOB", 1)
	pollTimeout := 2 * time.Minute

	log.Printf("submitting %d jobs (%d task(s) each) concurrently...", numJobs, tasksPerJob)

	start := time.Now()
	results := make([]jobResult, numJobs)
	var wg sync.WaitGroup
	for i := 0; i < numJobs; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			results[i] = runJob(i, tasksPerJob, pollTimeout)
		}(i)
	}
	wg.Wait()
	wallClock := time.Since(start)

	report(results, wallClock)
}

// runJob submits one job, polls it to a terminal status, then re-fetches it
// (and its tasks) once more so latency is computed from the server's own
// submitted_at/completed_at timestamps rather than this client's poll
// timing, which would otherwise blur the number by up to one poll interval.
func runJob(idx, tasksPerJob int, timeout time.Duration) jobResult {
	taskKeys := make([]string, tasksPerJob)
	for i := range taskKeys {
		taskKeys[i] = fmt.Sprintf("t%d", i)
	}

	jobID, err := submitJob(idx, taskKeys)
	if err != nil {
		return jobResult{err: fmt.Errorf("submit: %w", err)}
	}

	if err := pollUntilTerminal(jobID, timeout); err != nil {
		return jobResult{jobID: jobID, err: err}
	}

	job, err := getJob(jobID)
	if err != nil {
		return jobResult{jobID: jobID, err: fmt.Errorf("get job: %w", err)}
	}
	if job.CompletedAt == nil {
		return jobResult{jobID: jobID, err: fmt.Errorf("job terminal but completed_at is nil")}
	}

	tasks := make([]taskSummary, 0, tasksPerJob)
	for _, key := range taskKeys {
		t, err := getTask(jobID, key)
		if err != nil {
			return jobResult{jobID: jobID, err: fmt.Errorf("get task %s: %w", key, err)}
		}
		tasks = append(tasks, t)
	}

	return jobResult{
		jobID:   jobID,
		status:  job.Status,
		latency: job.CompletedAt.Sub(job.SubmittedAt),
		tasks:   tasks,
	}
}

func submitJob(idx int, taskKeys []string) (string, error) {
	taskInputs := make([]map[string]any, len(taskKeys))
	for i, key := range taskKeys {
		taskInputs[i] = map[string]any{
			"task_key":    key,
			"command":     "echo hello",
			"cpu_millis":  100,
			"memory_mb":   64,
			"timeout_sec": 30,
		}
	}
	body, _ := json.Marshal(map[string]any{
		"name":  fmt.Sprintf("loadtest-%d", idx),
		"tasks": taskInputs,
	})

	resp, err := http.Post(apiBase+"/jobs", "application/json", bytes.NewReader(body))
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		b, _ := io.ReadAll(resp.Body)
		return "", fmt.Errorf("status %d: %s", resp.StatusCode, b)
	}

	var job struct {
		ID string `json:"id"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&job); err != nil {
		return "", err
	}
	return job.ID, nil
}

func pollUntilTerminal(jobID string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		job, err := getJob(jobID)
		if err != nil {
			return err
		}
		if job.Status == "SUCCESS" || job.Status == "FAILED" {
			return nil
		}
		time.Sleep(500 * time.Millisecond)
	}
	return fmt.Errorf("timed out after %s", timeout)
}

type jobInfo struct {
	Status      string     `json:"status"`
	SubmittedAt time.Time  `json:"submitted_at"`
	CompletedAt *time.Time `json:"completed_at"`
}

func getJob(jobID string) (jobInfo, error) {
	resp, err := http.Get(apiBase + "/jobs/" + jobID)
	if err != nil {
		return jobInfo{}, err
	}
	defer resp.Body.Close()
	var j jobInfo
	if err := json.NewDecoder(resp.Body).Decode(&j); err != nil {
		return jobInfo{}, err
	}
	return j, nil
}

func getTask(jobID, taskKey string) (taskSummary, error) {
	resp, err := http.Get(apiBase + "/jobs/" + jobID + "/tasks/" + taskKey)
	if err != nil {
		return taskSummary{}, err
	}
	defer resp.Body.Close()
	var t struct {
		Status       string `json:"status"`
		AttemptCount int32  `json:"attempt_count"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&t); err != nil {
		return taskSummary{}, err
	}
	return taskSummary{taskKey: taskKey, status: t.Status, attemptCount: t.AttemptCount}, nil
}

func report(results []jobResult, wallClock time.Duration) {
	var latencies []time.Duration
	var submitFailures, jobFailures, totalTasks, failedTasks, retriedTasks int

	for _, r := range results {
		if r.err != nil {
			submitFailures++
			log.Printf("job %s failed: %v", r.jobID, r.err)
			continue
		}
		if r.status != "SUCCESS" {
			jobFailures++
		}
		latencies = append(latencies, r.latency)
		for _, t := range r.tasks {
			totalTasks++
			if t.status != "SUCCESS" {
				failedTasks++
			}
			if t.attemptCount > 1 {
				retriedTasks++
			}
		}
	}

	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })

	fmt.Println()
	fmt.Println("=== loadtest results ===")
	fmt.Printf("jobs submitted:      %d\n", len(results))
	fmt.Printf("wall clock:          %s\n", wallClock)
	if len(results) > 0 {
		fmt.Printf("throughput:          %.2f jobs/sec\n", float64(len(results))/wallClock.Seconds())
	}
	fmt.Printf("submit/poll errors:  %d\n", submitFailures)
	fmt.Printf("job failure rate:    %s\n", rate(jobFailures, len(results)))
	fmt.Printf("task failure rate:   %s\n", rate(failedTasks, totalTasks))
	fmt.Printf("task retry rate:     %s\n", rate(retriedTasks, totalTasks))
	if len(latencies) > 0 {
		fmt.Printf("job latency p50:     %s\n", percentile(latencies, 50))
		fmt.Printf("job latency p95:     %s\n", percentile(latencies, 95))
		fmt.Printf("job latency p99:     %s\n", percentile(latencies, 99))
		fmt.Printf("job latency max:     %s\n", latencies[len(latencies)-1])
	}

	if submitFailures > 0 || jobFailures > 0 {
		os.Exit(1)
	}
}

func rate(n, total int) string {
	if total == 0 {
		return "n/a"
	}
	return fmt.Sprintf("%.1f%% (%d/%d)", 100*float64(n)/float64(total), n, total)
}

// percentile returns the p-th percentile of a pre-sorted (ascending)
// duration slice using nearest-rank.
func percentile(sorted []time.Duration, p float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(math.Ceil(p/100*float64(len(sorted)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

func envInt(key string, fallback int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return fallback
}
