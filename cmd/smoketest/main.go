// Command smoketest is a fast, broad check that every service in the stack
// is up and can talk to its neighbors — apiserver, scheduler, worker,
// generator, and the shared postgres/redis/minio they depend on — rather
// than drilling into any one path in detail (that's what cmd/e2etest does
// for the file_uri -> generator -> binary_uri pipeline specifically).
//
// It runs three checks against an already-running local stack (e.g. one
// started with deploy/run-all.sh):
//
//  1. apiserver is reachable at all (apiserver -> postgres/redis).
//  2. A plain command task round-trips through scheduler -> worker and
//     back to SUCCESS (the execution path, no generator involved).
//  3. A file_uri task compiles via the generator and then executes on the
//     worker (the build path: apiserver -> minio -> generator -> minio ->
//     scheduler -> worker -> minio).
//
// Usage (run from the repo root, so testbinary/trainer.py resolves):
//
//	go run ./cmd/smoketest
package main

import (
	"bytes"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"time"
)

const apiBase = "http://localhost:3000"

type checkResult struct {
	name string
	err  error
}

func main() {
	results := []checkResult{
		runCheck("apiserver reachable", checkAPIServerUp),
		runCheck("command task executes on worker", checkCommandTask),
		runCheck("file_uri task compiles via generator and runs on worker", checkFileURITask),
	}

	fmt.Println()
	fmt.Println("=== smoketest results ===")
	failed := false
	for _, r := range results {
		status := "PASS"
		if r.err != nil {
			status = "FAIL: " + r.err.Error()
			failed = true
		}
		fmt.Printf("%-60s %s\n", r.name, status)
	}
	if failed {
		os.Exit(1)
	}
}

func runCheck(name string, fn func() error) checkResult {
	log.Printf("==> %s", name)
	return checkResult{name: name, err: fn()}
}

// checkAPIServerUp confirms the API server is listening and can round-trip
// a request through Postgres (ListJobs always queries it, even for an empty
// result), which is as far as "is it up" can be checked without already
// having a job to look at.
func checkAPIServerUp() error {
	resp, err := http.Get(apiBase + "/jobs?limit=1")
	if err != nil {
		return fmt.Errorf("GET /jobs: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("GET /jobs: status %d: %s", resp.StatusCode, b)
	}
	return nil
}

// checkCommandTask submits a task that just runs a shell command in the
// worker's default image — no binary_uri, no file_uri — the simplest
// possible round trip through apiserver -> postgres -> redis -> scheduler
// -> worker (docker) -> back.
func checkCommandTask() error {
	taskKey := "smoke-cmd"
	jobID, err := submitJob(map[string]any{
		"name": "smoketest-command-" + randomSuffix(),
		"tasks": []map[string]any{
			{
				"task_key":    taskKey,
				"command":     "echo hello-from-worker",
				"cpu_millis":  250,
				"memory_mb":   128,
				"timeout_sec": 60,
			},
		},
	})
	if err != nil {
		return fmt.Errorf("submit job: %w", err)
	}

	jobStatus, task, err := waitForTerminal(jobID, taskKey, 2*time.Minute)
	if err != nil {
		return err
	}
	if jobStatus != "SUCCESS" || task.Status != "SUCCESS" {
		return fmt.Errorf("job=%s task=%s (expected SUCCESS/SUCCESS)", jobStatus, task.Status)
	}
	return nil
}

// checkFileURITask presign-uploads testbinary/trainer.py, submits a task
// referencing it as file_uri, and waits for the full build-then-run path to
// land on SUCCESS with a populated binary_uri — proof the generator
// actually produced and uploaded an artifact, not just that the job
// completed.
func checkFileURITask() error {
	source, err := os.ReadFile("testbinary/trainer.py")
	if err != nil {
		return fmt.Errorf("read testbinary/trainer.py (run this from the repo root): %w", err)
	}

	fileURI, err := presignAndUpload(source, "trainer.py")
	if err != nil {
		return fmt.Errorf("upload source: %w", err)
	}

	taskKey := "smoke-file"
	jobID, err := submitJob(map[string]any{
		"name": "smoketest-file-uri-" + randomSuffix(),
		"tasks": []map[string]any{
			{
				"task_key":    taskKey,
				"file_uri":    fileURI,
				"language":    "python",
				"cpu_millis":  500,
				"memory_mb":   256,
				"timeout_sec": 120,
			},
		},
	})
	if err != nil {
		return fmt.Errorf("submit job: %w", err)
	}

	jobStatus, task, err := waitForTerminal(jobID, taskKey, 5*time.Minute)
	if err != nil {
		return err
	}
	if jobStatus != "SUCCESS" || task.Status != "SUCCESS" {
		buildLog := "<none>"
		if task.BuildLogURI != nil {
			buildLog = *task.BuildLogURI
		}
		return fmt.Errorf("job=%s task=%s build_log_uri=%s", jobStatus, task.Status, buildLog)
	}
	if task.BinaryURI == nil || *task.BinaryURI == "" {
		return fmt.Errorf("task succeeded but binary_uri is empty — generator may not have run")
	}
	return nil
}

// --- shared helpers ---

func submitJob(body map[string]any) (jobID string, err error) {
	b, _ := json.Marshal(body)
	resp, err := http.Post(apiBase+"/jobs", "application/json", bytes.NewReader(b))
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		respBody, _ := io.ReadAll(resp.Body)
		return "", fmt.Errorf("status %d: %s", resp.StatusCode, respBody)
	}
	var job struct {
		ID string `json:"id"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&job); err != nil {
		return "", err
	}
	return job.ID, nil
}

type taskInfo struct {
	Status      string  `json:"status"`
	BinaryURI   *string `json:"binary_uri"`
	BuildLogURI *string `json:"build_log_uri"`
}

// waitForTerminal polls a job and one of its tasks until the job reaches a
// terminal status (SUCCESS/FAILED) or timeout elapses.
func waitForTerminal(jobID, taskKey string, timeout time.Duration) (jobStatus string, task taskInfo, err error) {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		jobStatus, err = getJobStatus(jobID)
		if err != nil {
			return "", taskInfo{}, err
		}
		if jobStatus == "SUCCESS" || jobStatus == "FAILED" {
			task, err = getTask(jobID, taskKey)
			return jobStatus, task, err
		}
		time.Sleep(2 * time.Second)
	}
	return "", taskInfo{}, fmt.Errorf("timed out after %s waiting for job %s", timeout, jobID)
}

func getJobStatus(jobID string) (string, error) {
	resp, err := http.Get(apiBase + "/jobs/" + jobID)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	var job struct {
		Status string `json:"status"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&job); err != nil {
		return "", err
	}
	return job.Status, nil
}

func getTask(jobID, taskKey string) (taskInfo, error) {
	resp, err := http.Get(apiBase + "/jobs/" + jobID + "/tasks/" + taskKey)
	if err != nil {
		return taskInfo{}, err
	}
	defer resp.Body.Close()
	var task taskInfo
	if err := json.NewDecoder(resp.Body).Decode(&task); err != nil {
		return taskInfo{}, err
	}
	return task, nil
}

func presignAndUpload(data []byte, filename string) (string, error) {
	body, _ := json.Marshal(map[string]string{"filename": filename})
	resp, err := http.Post(apiBase+"/artifacts/upload-url", "application/json", bytes.NewReader(body))
	if err != nil {
		return "", fmt.Errorf("presign request: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		return "", fmt.Errorf("presign request: status %d: %s", resp.StatusCode, b)
	}

	var presign struct {
		UploadURL string `json:"upload_url"`
		ObjectURI string `json:"object_uri"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&presign); err != nil {
		return "", fmt.Errorf("decode presign response: %w", err)
	}

	putReq, err := http.NewRequest(http.MethodPut, presign.UploadURL, bytes.NewReader(data))
	if err != nil {
		return "", fmt.Errorf("build upload request: %w", err)
	}
	putResp, err := http.DefaultClient.Do(putReq)
	if err != nil {
		return "", fmt.Errorf("upload to presigned URL: %w", err)
	}
	defer putResp.Body.Close()
	if putResp.StatusCode/100 != 2 {
		b, _ := io.ReadAll(putResp.Body)
		return "", fmt.Errorf("upload: status %d: %s", putResp.StatusCode, b)
	}
	return presign.ObjectURI, nil
}

// randomSuffix gives each smoketest run its own job name suffix so repeated
// runs don't visually blur together in job listings.
func randomSuffix() string {
	buf := make([]byte, 4)
	_, _ = rand.Read(buf)
	return fmt.Sprintf("%x", buf)
}
