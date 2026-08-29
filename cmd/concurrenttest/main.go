// Command concurrenttest submits a single job with three independent
// tasks — testbinary/heavy_task.js, light_task.cpp, and medium_task.java —
// none depending on the others, so all three go through file_uri ->
// generator -> binary_uri -> worker at the same time: three languages
// building concurrently across the generator's build slots, then three
// binaries (js/pkg, statically-linked C++, GraalVM native-image) running
// concurrently across the worker fleet.
//
// Run against an already-running local stack (e.g. one started with
// deploy/run-all.sh), from the repo root so testbinary/ resolves:
//
//	go run ./cmd/concurrenttest
package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"time"
)

const apiBase = "http://localhost:3000"

// task pairs a testbinary source file with the language the generator
// should compile it as and the task_key it gets in the submitted job.
type task struct {
	taskKey  string
	file     string
	language string
}

var tasks = []task{
	{taskKey: "heavy", file: "testbinary/heavy_task.js", language: "javascript"},
	{taskKey: "light", file: "testbinary/light_task.cpp", language: "cpp"},
	{taskKey: "medium", file: "testbinary/medium_task.java", language: "java"},
}

func main() {
	jobID := submitJob()
	log.Printf("submitted job %s with tasks: heavy (js), light (cpp), medium (java) — all independent, building/running concurrently", jobID)

	deadline := time.Now().Add(10 * time.Minute)
	for time.Now().Before(deadline) {
		status := getJobStatus(jobID)
		if status == "SUCCESS" || status == "FAILED" {
			reportResults(jobID, status)
			return
		}
		time.Sleep(3 * time.Second)
	}
	log.Fatal("timed out after 10 minutes waiting for job completion")
}

func submitJob() string {
	taskInputs := make([]map[string]any, len(tasks))
	for i, t := range tasks {
		source, err := os.ReadFile(t.file)
		if err != nil {
			log.Fatalf("read %s (run this from the repo root): %v", t.file, err)
		}
		fileURI := presignAndUpload(source, filepath.Base(t.file))
		log.Printf("uploaded %s -> %s", t.file, fileURI)

		taskInputs[i] = map[string]any{
			"task_key": t.taskKey,
			// No depends_on on any of these — that's what makes all three
			// concurrent instead of sequential.
			"file_uri":    fileURI,
			"language":    t.language,
			"cpu_millis":  1000,
			"memory_mb":   512,
			"timeout_sec": 120,
		}
	}

	body, _ := json.Marshal(map[string]any{
		"name":  "concurrenttest",
		"tasks": taskInputs,
	})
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
	return job.ID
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
		log.Fatalf("upload %s to presigned URL: %v", filename, err)
	}
	defer putResp.Body.Close()
	if putResp.StatusCode/100 != 2 {
		b, _ := io.ReadAll(putResp.Body)
		log.Fatalf("upload %s: status %d: %s", filename, putResp.StatusCode, b)
	}

	return presign.ObjectURI
}

func getJobStatus(jobID string) string {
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
	return job.Status
}

type taskInfo struct {
	Status      string  `json:"status"`
	BinaryURI   *string `json:"binary_uri"`
	BuildLogURI *string `json:"build_log_uri"`
}

func getTask(jobID, taskKey string) taskInfo {
	resp, err := http.Get(apiBase + "/jobs/" + jobID + "/tasks/" + taskKey)
	if err != nil {
		log.Fatalf("get task %s: %v", taskKey, err)
	}
	defer resp.Body.Close()
	var t taskInfo
	if err := json.NewDecoder(resp.Body).Decode(&t); err != nil {
		log.Fatalf("decode task %s: %v", taskKey, err)
	}
	return t
}

func reportResults(jobID, jobStatus string) {
	fmt.Printf("\njob %s: %s\n\n", jobID, jobStatus)

	allPassed := true
	for _, t := range tasks {
		info := getTask(jobID, t.taskKey)
		binaryURI := "<none>"
		if info.BinaryURI != nil {
			binaryURI = *info.BinaryURI
		}
		result := "PASS"
		if info.Status != "SUCCESS" {
			result = "FAIL"
			allPassed = false
		}
		fmt.Printf("%-8s %-11s %-7s binary_uri=%s\n", t.taskKey, t.language, result, binaryURI)
		if info.Status != "SUCCESS" && info.BuildLogURI != nil {
			fmt.Printf("%-8s build_log_uri=%s\n", "", *info.BuildLogURI)
		}
	}

	if !allPassed || jobStatus != "SUCCESS" {
		os.Exit(1)
	}
}
