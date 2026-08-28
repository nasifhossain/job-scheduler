package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"strconv"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/nasifhossain/job-scheduler/internal/artifactstore"
	"github.com/nasifhossain/job-scheduler/internal/logstore"
	"github.com/nasifhossain/job-scheduler/internal/schedulerpb"
	"github.com/nasifhossain/job-scheduler/internal/taskrunner"
)

type worker struct {
	client    schedulerpb.SchedulerWorkerClient
	runner    *taskrunner.Runner
	logs      *logstore.Store      // nil if log upload is disabled
	artifacts *artifactstore.Store // nil if MINIO_ENDPOINT is unset
}

func main() {
	schedulerAddr := envOr("SCHEDULER_GRPC_ADDR", "localhost:50051")
	cpuMillis := envInt("WORKER_CPU_MILLIS", 4000)
	memoryMB := envInt("WORKER_MEMORY_MB", 8192)
	gpuUnits := envInt("WORKER_GPU_UNITS", 0)
	defaultImage := envOr("WORKER_DEFAULT_IMAGE", "alpine:3.20")

	hostname, err := os.Hostname()
	if err != nil {
		hostname = "unknown-worker"
	}
	if v := os.Getenv("WORKER_NAME"); v != "" {
		hostname = v
	}

	runner, err := taskrunner.New(defaultImage)
	if err != nil {
		log.Fatalf("failed to create docker task runner: %v", err)
	}
	defer runner.Close()

	var logs *logstore.Store
	if endpoint := os.Getenv("MINIO_ENDPOINT"); endpoint != "" {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		logs, err = logstore.New(ctx, endpoint,
			envOr("MINIO_ACCESS_KEY", "minioadmin"),
			envOr("MINIO_SECRET_KEY", "minioadmin"),
			envOr("MINIO_BUCKET", "task-logs"),
			envInt("MINIO_USE_SSL", 0) != 0,
		)
		cancel()
		if err != nil {
			log.Fatalf("failed to connect to log storage at %s: %v", endpoint, err)
		}
		log.Printf("log storage: uploading task logs to %s", endpoint)
	} else {
		log.Printf("log storage: MINIO_ENDPOINT not set, task logs will only go to this worker's own log stream")
	}

	var artifacts *artifactstore.Store
	if endpoint := os.Getenv("MINIO_ENDPOINT"); endpoint != "" {
		artifacts, err = artifactstore.New(endpoint,
			envOr("MINIO_ACCESS_KEY", "minioadmin"),
			envOr("MINIO_SECRET_KEY", "minioadmin"),
			envInt("MINIO_USE_SSL", 0) != 0,
		)
		if err != nil {
			log.Fatalf("failed to set up artifact fetcher for %s: %v", endpoint, err)
		}
		log.Printf("artifact fetch: fetching task binaries from %s when a task declares binary_uri", endpoint)
	} else {
		log.Printf("artifact fetch: MINIO_ENDPOINT not set, tasks with binary_uri will fail")
	}

	conn, err := grpc.NewClient(schedulerAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("failed to dial scheduler at %s: %v", schedulerAddr, err)
	}
	defer conn.Close()
	client := schedulerpb.NewSchedulerWorkerClient(conn)

	w := &worker{client: client, runner: runner, logs: logs, artifacts: artifacts}

	ctx := context.Background()

	regResp, err := client.RegisterWorker(ctx, &schedulerpb.RegisterWorkerRequest{
		Hostname: hostname,
		Capacity: &schedulerpb.Capacity{
			CpuMillis: int32(cpuMillis),
			MemoryMb:  int32(memoryMB),
			GpuUnits:  int32(gpuUnits),
		},
	})
	if err != nil {
		log.Fatalf("failed to register with scheduler: %v", err)
	}
	workerID := regResp.GetWorkerId()
	log.Printf("registered as worker %s (%s)", workerID, hostname)

	go heartbeatLoop(ctx, client, workerID)

	stream, err := client.AssignTask(ctx, &schedulerpb.AssignTaskRequest{WorkerId: workerID})
	if err != nil {
		log.Fatalf("failed to open assignment stream: %v", err)
	}

	for {
		assignment, err := stream.Recv()
		if err != nil {
			log.Fatalf("assignment stream closed: %v", err)
		}
		w.runTask(ctx, workerID, assignment)
	}
}

func (w *worker) runTask(ctx context.Context, workerID string, a *schedulerpb.TaskAssignment) {
	log.Printf("received task %s (%s), attempt %d: %s", a.GetTaskId(), a.GetTaskKey(), a.GetAttemptNo(), a.GetCommand())

	if _, err := w.client.ReportStarted(ctx, &schedulerpb.ReportStartedRequest{
		WorkerId: workerID,
		TaskId:   a.GetTaskId(),
	}); err != nil {
		log.Printf("ReportStarted failed for task %s: %v", a.GetTaskId(), err)
	}

	timeout := time.Duration(a.GetTimeoutSec()) * time.Second
	if timeout <= 0 {
		timeout = 10 * time.Minute
	}
	runCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	stopRenewal := make(chan struct{})
	go renewLeaseLoop(ctx, w.client, workerID, a.GetTaskId(), stopRenewal)
	defer close(stopRenewal)

	resources := a.GetResources()

	var result *taskrunner.Result
	var runErr error
	if a.GetBinaryUri() != "" {
		result, runErr = w.runBinaryTask(runCtx, workerID, a, resources.GetCpuMillis(), resources.GetMemoryMb())
		if runErr != nil {
			// runBinaryTask already reported the failure with a reason
			// distinguishing fetch/checksum problems from execution ones.
			return
		}
	} else {
		result, runErr = w.runner.Run(runCtx, a.GetImage(), a.GetCommand(), resources.GetCpuMillis(), resources.GetMemoryMb())
		if runErr != nil {
			// The container never produced a result (couldn't pull the image,
			// couldn't create/start it, etc.) — there's no output to upload.
			if _, err := w.client.ReportFailed(ctx, &schedulerpb.ReportFailedRequest{
				WorkerId:      workerID,
				TaskId:        a.GetTaskId(),
				FailureReason: runErr.Error(),
				ExitCode:      -1,
			}); err != nil {
				log.Printf("ReportFailed failed for task %s: %v", a.GetTaskId(), err)
			}
			return
		}
	}

	logURI := w.uploadLog(ctx, a.GetTaskId(), a.GetAttemptNo(), result.Output)

	if result.ExitCode != 0 {
		if _, err := w.client.ReportFailed(ctx, &schedulerpb.ReportFailedRequest{
			WorkerId:      workerID,
			TaskId:        a.GetTaskId(),
			FailureReason: "container exited non-zero",
			ExitCode:      int32(result.ExitCode),
			LogUri:        logURI,
		}); err != nil {
			log.Printf("ReportFailed failed for task %s: %v", a.GetTaskId(), err)
		}
		return
	}

	if _, err := w.client.ReportCompleted(ctx, &schedulerpb.ReportCompletedRequest{
		WorkerId: workerID,
		TaskId:   a.GetTaskId(),
		ExitCode: 0,
		LogUri:   logURI,
	}); err != nil {
		log.Printf("ReportCompleted failed for task %s: %v", a.GetTaskId(), err)
	}
}

// runBinaryTask fetches and checksum-verifies the task's declared artifact,
// then runs it directly (no shell). Any failure here is reported with a
// reason prefix that distinguishes "couldn't get a trustworthy binary" from
// an execution failure — those need different responses operationally (a
// checksum mismatch means re-upload, not retry) even though both currently
// go through the same retry/backoff path.
func (w *worker) runBinaryTask(ctx context.Context, workerID string, a *schedulerpb.TaskAssignment, cpuMillis, memoryMB int32) (*taskrunner.Result, error) {
	report := func(reason string) {
		if _, err := w.client.ReportFailed(ctx, &schedulerpb.ReportFailedRequest{
			WorkerId:      workerID,
			TaskId:        a.GetTaskId(),
			FailureReason: reason,
			ExitCode:      -1,
		}); err != nil {
			log.Printf("ReportFailed failed for task %s: %v", a.GetTaskId(), err)
		}
	}

	if w.artifacts == nil {
		err := fmt.Errorf("artifact fetch: worker has no MINIO_ENDPOINT configured")
		report(err.Error())
		return nil, err
	}

	fetchCtx, cancel := context.WithTimeout(ctx, 60*time.Second)
	binary, err := w.artifacts.Fetch(fetchCtx, a.GetBinaryUri(), a.GetBinarySha256())
	cancel()
	if err != nil {
		report("artifact fetch: " + err.Error())
		return nil, err
	}

	result, err := w.runner.RunBinary(ctx, a.GetImage(), binary, cpuMillis, memoryMB)
	if err != nil {
		report(err.Error())
		return nil, err
	}
	return result, nil
}

// uploadLog ships output to object storage if configured, and always echoes
// it to this worker's own log stream regardless — the local copy is free
// and useful for `docker logs` debugging even when the durable copy exists.
func (w *worker) uploadLog(ctx context.Context, taskID string, attemptNo int32, output []byte) string {
	if len(output) > 0 {
		log.Printf("[%s] %s", taskID, output)
	}
	if w.logs == nil {
		return ""
	}
	uploadCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	uri, err := w.logs.UploadLog(uploadCtx, taskID, attemptNo, output)
	if err != nil {
		log.Printf("failed to upload log for task %s: %v", taskID, err)
		return ""
	}
	return uri
}

// renewLeaseLoop renews a running task's lease roughly every LeaseTTL/3 (the
// same 5s cadence redisstore.LeaseTTL=15s is sized around) until the task
// finishes. If the scheduler ever stops granting renewal — because the
// lease already expired and was reassigned elsewhere — that's logged but
// intentionally not fatal here: the in-flight command still finishes
// locally, and whichever report lands (this worker's or the new owner's)
// will win in Postgres.
func renewLeaseLoop(ctx context.Context, client schedulerpb.SchedulerWorkerClient, workerID, taskID string, stop <-chan struct{}) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
			resp, err := client.RenewLease(ctx, &schedulerpb.RenewLeaseRequest{WorkerId: workerID, TaskId: taskID})
			if err != nil {
				log.Printf("lease renewal failed for task %s: %v", taskID, err)
				continue
			}
			if !resp.GetGranted() {
				log.Printf("WARNING: lease for task %s no longer granted to this worker", taskID)
			}
		}
	}
}

func heartbeatLoop(ctx context.Context, client schedulerpb.SchedulerWorkerClient, workerID string) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for range ticker.C {
		if _, err := client.Heartbeat(ctx, &schedulerpb.HeartbeatRequest{WorkerId: workerID}); err != nil {
			log.Printf("heartbeat failed: %v", err)
		}
	}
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
