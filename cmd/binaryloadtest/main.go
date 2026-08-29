// Command binaryloadtest hammers the file_uri -> generator -> binary_uri ->
// worker pipeline: it round-robins through every source file in testbinary/,
// submitting one job per file at a sustained target rate (default 100
// jobs/sec), and reports two distinct phases separately rather than one
// blended number:
//
//   - submission: can apiserver/scheduler actually ingest and enqueue
//     requests at the target rate? (POST /jobs latency, achieved rate,
//     submit error rate)
//   - drain: builds are inherently slow and generator concurrency is
//     limited (GENERATOR_MAX_CONCURRENT_BUILDS, default 2) — a 100/sec
//     submission rate against a build backend that can only run a couple of
//     compiles at once will queue up fast, so completion never happens at
//     the submission rate. How long the resulting backlog takes to fully
//     drain, and the per-language latency/failure breakdown once it does,
//     is the actually meaningful signal here.
//
// Run against an already-running local stack, from the repo root so
// testbinary/ resolves:
//
//	go run ./cmd/binaryloadtest
//	LOADTEST_RATE=100 LOADTEST_DURATION_SEC=10 go run ./cmd/binaryloadtest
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
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

const apiBase = "http://localhost:3000"

var languageByExt = map[string]string{
	".js":   "javascript",
	".cpp":  "cpp",
	".c":    "c",
	".java": "java",
	".py":   "python",
	".go":   "go",
}

type sourceFile struct {
	path     string
	language string
	fileURI  string // filled in once, up front — every job round-robining onto this file reuses it
}

type jobResult struct {
	err          error
	language     string
	submitLat    time.Duration // time POST /jobs itself took to return
	submittedAt  time.Time
	completedAt  time.Time
	status       string
	binaryURI    *string
	buildLogURI  *string
	attemptCount int32
}

func main() {
	rate := envInt("LOADTEST_RATE", 100) // jobs/sec, submission phase
	durationSec := envInt("LOADTEST_DURATION_SEC", 10)
	drainTimeout := time.Duration(envInt("LOADTEST_DRAIN_TIMEOUT_SEC", 900)) * time.Second
	totalJobs := rate * durationSec

	files := loadSourceFiles()
	if len(files) == 0 {
		log.Fatal("no recognized source files found in testbinary/")
	}
	log.Printf("round-robining over %d source file(s): %s", len(files), fileNames(files))
	log.Printf("target: %d jobs/sec for %ds = %d jobs total", rate, durationSec, totalJobs)

	results := make([]jobResult, totalJobs)
	var wg sync.WaitGroup

	interval := time.Second / time.Duration(rate)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	submitStart := time.Now()
	for i := 0; i < totalJobs; i++ {
		<-ticker.C
		f := files[i%len(files)]
		wg.Add(1)
		go func(i int, f sourceFile) {
			defer wg.Done()
			results[i] = runJob(i, f, drainTimeout)
		}(i, f)
	}
	submitPhase := time.Since(submitStart)
	log.Printf("submission phase done in %s (target %s) — waiting for the build/run backlog to drain...", submitPhase, time.Duration(durationSec)*time.Second)

	drainStart := time.Now()
	wg.Wait()
	drainDuration := time.Since(drainStart)

	report(files, results, submitPhase, drainDuration, rate)
}

// loadSourceFiles discovers every recognized-extension file in testbinary/
// and presign-uploads each exactly once — jobs round-robin onto these
// shared file_uris rather than re-uploading identical bytes per job.
func loadSourceFiles() []sourceFile {
	entries, err := os.ReadDir("testbinary")
	if err != nil {
		log.Fatalf("read testbinary/ (run this from the repo root): %v", err)
	}

	var files []sourceFile
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		lang, ok := languageByExt[filepath.Ext(e.Name())]
		if !ok {
			continue
		}
		path := filepath.Join("testbinary", e.Name())
		data, err := os.ReadFile(path)
		if err != nil {
			log.Fatalf("read %s: %v", path, err)
		}
		fileURI := presignAndUpload(data, e.Name())
		log.Printf("uploaded %s (%s) -> %s", path, lang, fileURI)
		files = append(files, sourceFile{path: path, language: lang, fileURI: fileURI})
	}
	return files
}

func fileNames(files []sourceFile) string {
	names := make([]string, len(files))
	for i, f := range files {
		names[i] = filepath.Base(f.path)
	}
	return strings.Join(names, ", ")
}

func runJob(idx int, f sourceFile, timeout time.Duration) jobResult {
	submitStart := time.Now()
	jobID, taskKey, err := submitJob(idx, f)
	submitLat := time.Since(submitStart)
	if err != nil {
		return jobResult{err: fmt.Errorf("submit: %w", err), language: f.language, submitLat: submitLat}
	}

	if err := pollUntilTerminal(jobID, timeout); err != nil {
		return jobResult{err: err, language: f.language, submitLat: submitLat}
	}

	job, err := getJob(jobID)
	if err != nil {
		return jobResult{err: fmt.Errorf("get job: %w", err), language: f.language, submitLat: submitLat}
	}
	task, err := getTask(jobID, taskKey)
	if err != nil {
		return jobResult{err: fmt.Errorf("get task: %w", err), language: f.language, submitLat: submitLat}
	}

	completedAt := job.SubmittedAt
	if job.CompletedAt != nil {
		completedAt = *job.CompletedAt
	}

	return jobResult{
		language:     f.language,
		submitLat:    submitLat,
		submittedAt:  job.SubmittedAt,
		completedAt:  completedAt,
		status:       task.Status,
		binaryURI:    task.BinaryURI,
		buildLogURI:  task.BuildLogURI,
		attemptCount: task.AttemptCount,
	}
}

func submitJob(idx int, f sourceFile) (jobID, taskKey string, err error) {
	taskKey = "t"
	body, _ := json.Marshal(map[string]any{
		"name": fmt.Sprintf("binaryloadtest-%s-%d", f.language, idx),
		"tasks": []map[string]any{
			{
				"task_key":    taskKey,
				"file_uri":    f.fileURI,
				"language":    f.language,
				"cpu_millis":  500,
				"memory_mb":   512,
				"timeout_sec": 120,
			},
		},
	})

	resp, err := http.Post(apiBase+"/jobs", "application/json", bytes.NewReader(body))
	if err != nil {
		return "", "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		b, _ := io.ReadAll(resp.Body)
		return "", "", fmt.Errorf("status %d: %s", resp.StatusCode, b)
	}

	var job struct {
		ID string `json:"id"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&job); err != nil {
		return "", "", err
	}
	return job.ID, taskKey, nil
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
		time.Sleep(2 * time.Second)
	}
	return fmt.Errorf("timed out after %s waiting for job %s", timeout, jobID)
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

type taskInfo struct {
	Status       string  `json:"status"`
	AttemptCount int32   `json:"attempt_count"`
	BinaryURI    *string `json:"binary_uri"`
	BuildLogURI  *string `json:"build_log_uri"`
}

func getTask(jobID, taskKey string) (taskInfo, error) {
	resp, err := http.Get(apiBase + "/jobs/" + jobID + "/tasks/" + taskKey)
	if err != nil {
		return taskInfo{}, err
	}
	defer resp.Body.Close()
	var t taskInfo
	if err := json.NewDecoder(resp.Body).Decode(&t); err != nil {
		return taskInfo{}, err
	}
	return t, nil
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
		log.Fatalf("upload %s: %v", filename, err)
	}
	defer putResp.Body.Close()
	if putResp.StatusCode/100 != 2 {
		b, _ := io.ReadAll(putResp.Body)
		log.Fatalf("upload %s: status %d: %s", filename, putResp.StatusCode, b)
	}

	return presign.ObjectURI
}

func report(files []sourceFile, results []jobResult, submitPhase, drainDuration time.Duration, targetRate int) {
	var submitLatencies []time.Duration
	var submitErrors int

	type langStats struct {
		total, success, failed, retried int
		latencies                       []time.Duration
	}
	byLang := map[string]*langStats{}
	for _, f := range files {
		if byLang[f.language] == nil {
			byLang[f.language] = &langStats{}
		}
	}

	for _, r := range results {
		submitLatencies = append(submitLatencies, r.submitLat)
		if r.err != nil {
			submitErrors++
			log.Printf("job failed (%s): %v", r.language, r.err)
			continue
		}
		s := byLang[r.language]
		s.total++
		if r.status == "SUCCESS" {
			s.success++
			s.latencies = append(s.latencies, r.completedAt.Sub(r.submittedAt))
		} else {
			s.failed++
		}
		if r.attemptCount > 1 {
			s.retried++
		}
	}

	sort.Slice(submitLatencies, func(i, j int) bool { return submitLatencies[i] < submitLatencies[j] })

	fmt.Println()
	fmt.Println("=== submission phase ===")
	fmt.Printf("jobs submitted:       %d\n", len(results))
	fmt.Printf("target rate:          %d jobs/sec\n", targetRate)
	fmt.Printf("actual submit window: %s\n", submitPhase)
	fmt.Printf("achieved rate:        %.1f jobs/sec\n", float64(len(results))/submitPhase.Seconds())
	fmt.Printf("submit errors:        %s\n", rate(submitErrors, len(results)))
	if len(submitLatencies) > 0 {
		fmt.Printf("POST /jobs p50:       %s\n", percentile(submitLatencies, 50))
		fmt.Printf("POST /jobs p95:       %s\n", percentile(submitLatencies, 95))
		fmt.Printf("POST /jobs p99:       %s\n", percentile(submitLatencies, 99))
	}

	fmt.Println()
	fmt.Println("=== drain phase (build + run to completion) ===")
	fmt.Printf("backlog drain time:   %s\n", drainDuration)
	fmt.Println()
	fmt.Printf("%-12s %-8s %-10s %-10s %-8s %-10s %-10s %-10s\n", "language", "total", "success", "failed", "retried", "p50", "p95", "max")
	languages := make([]string, 0, len(byLang))
	for lang := range byLang {
		languages = append(languages, lang)
	}
	sort.Strings(languages)

	langsFailed := 0
	for _, lang := range languages {
		s := byLang[lang]
		if s.total == 0 {
			continue
		}
		sort.Slice(s.latencies, func(i, j int) bool { return s.latencies[i] < s.latencies[j] })
		var p50, p95, max time.Duration
		if len(s.latencies) > 0 {
			p50 = percentile(s.latencies, 50)
			p95 = percentile(s.latencies, 95)
			max = s.latencies[len(s.latencies)-1]
		}
		fmt.Printf("%-12s %-8d %-10d %-10d %-8d %-10s %-10s %-10s\n",
			lang, s.total, s.success, s.failed, s.retried, p50, p95, max)
		if s.failed > 0 {
			langsFailed++
		}
	}

	if submitErrors > 0 || langsFailed > 0 {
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
