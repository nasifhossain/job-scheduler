// Command e2etest exercises the full file_uri -> generator -> binary_uri ->
// worker pipeline end to end against an already-running local stack
// (apiserver, scheduler, at least one generator, at least one worker, and
// MinIO all reachable). It does not start any of those itself — run it once
// the stack is up:
//
//	go run ./cmd/e2etest
//
// It submits a job with a single Python task built from testbinary/trainer.py,
// polls until the job reaches a terminal status, and reports whether the
// task ended SUCCESS with a populated binary_uri (proof the generator
// actually compiled it) rather than just checking the job's own status.
package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"time"
)

const apiBase = "http://localhost:3000"

func main() {
	source, err := os.ReadFile("testbinary/trainer.py")
	if err != nil {
		log.Fatalf("read testbinary/trainer.py (run this from the repo root): %v", err)
	}

	fileURI := presignAndUpload(source, "trainer.py")
	log.Printf("uploaded source to %s", fileURI)

	jobID, taskKey := submitJob(fileURI)
	log.Printf("submitted job %s (task %s), polling for completion...", jobID, taskKey)

	deadline := time.Now().Add(5 * time.Minute)
	for time.Now().Before(deadline) {
		status, task := pollJob(jobID, taskKey)
		if status == "SUCCESS" || status == "FAILED" {
			reportResult(status, task)
			return
		}
		time.Sleep(3 * time.Second)
	}
	log.Fatal("timed out after 5 minutes waiting for job completion")
}

func presignAndUpload(data []byte, filename string) string {
	body, _ := json.Marshal(map[string]string{"filename": filename})
	resp, err := http.Post(apiBase+"/artifacts/upload-url", "application/json", bytes.NewReader(body))
	if err != nil {
		log.Fatalf("presign request: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		log.Fatalf("presign request: status %d: %s", resp.StatusCode, b)
	}

	var presign struct {
		UploadURL string `json:"upload_url"`
		ObjectURI string `json:"object_uri"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&presign); err != nil {
		log.Fatalf("decode presign response: %v", err)
	}

	putReq, err := http.NewRequest(http.MethodPut, presign.UploadURL, bytes.NewReader(data))
	if err != nil {
		log.Fatalf("build upload request: %v", err)
	}
	putResp, err := http.DefaultClient.Do(putReq)
	if err != nil {
		log.Fatalf("upload source to presigned URL: %v", err)
	}
	defer putResp.Body.Close()
	if putResp.StatusCode/100 != 2 {
		b, _ := io.ReadAll(putResp.Body)
		log.Fatalf("upload source: status %d: %s", putResp.StatusCode, b)
	}

	return presign.ObjectURI
}

func submitJob(fileURI string) (jobID, taskKey string) {
	taskKey = "train"
	reqBody := map[string]any{
		"name": "e2etest-file-uri",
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
	}
	body, _ := json.Marshal(reqBody)
	resp, err := http.Post(apiBase+"/jobs", "application/json", bytes.NewReader(body))
	if err != nil {
		log.Fatalf("submit job: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		b, _ := io.ReadAll(resp.Body)
		log.Fatalf("submit job: status %d: %s", resp.StatusCode, b)
	}

	var job struct {
		ID string `json:"id"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&job); err != nil {
		log.Fatalf("decode job response: %v", err)
	}
	return job.ID, taskKey
}

type taskInfo struct {
	Status      string  `json:"status"`
	BinaryURI   *string `json:"binary_uri"`
	BuildLogURI *string `json:"build_log_uri"`
}

func pollJob(jobID, taskKey string) (jobStatus string, task taskInfo) {
	resp, err := http.Get(apiBase + "/jobs/" + jobID)
	if err != nil {
		log.Fatalf("get job: %v", err)
	}
	defer resp.Body.Close()
	var job struct {
		Status string `json:"status"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&job); err != nil {
		log.Fatalf("decode job: %v", err)
	}

	taskResp, err := http.Get(apiBase + "/jobs/" + jobID + "/tasks/" + taskKey)
	if err != nil {
		log.Fatalf("get task: %v", err)
	}
	defer taskResp.Body.Close()
	if err := json.NewDecoder(taskResp.Body).Decode(&task); err != nil {
		log.Fatalf("decode task: %v", err)
	}

	return job.Status, task
}

func reportResult(status string, task taskInfo) {
	binaryURI := "<none>"
	if task.BinaryURI != nil {
		binaryURI = *task.BinaryURI
	}
	buildLogURI := "<none>"
	if task.BuildLogURI != nil {
		buildLogURI = *task.BuildLogURI
	}
	fmt.Printf("job status: %s\ntask status: %s\nbinary_uri: %s\nbuild_log_uri: %s\n", status, task.Status, binaryURI, buildLogURI)

	if status == "SUCCESS" && task.Status == "SUCCESS" && task.BinaryURI != nil && *task.BinaryURI != "" {
		fmt.Println("PASS: file_uri -> generator -> binary_uri -> worker pipeline succeeded end to end")
		return
	}
	fmt.Println("FAIL: see build_log_uri/task attempts for details")
	os.Exit(1)
}
