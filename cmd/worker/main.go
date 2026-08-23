package main

import (
	"context"
	"io"
	"log"
	"os"
	"os/exec"
	"strconv"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/nasifhossain/job-scheduler/internal/schedulerpb"
)

func main() {
	schedulerAddr := envOr("SCHEDULER_GRPC_ADDR", "localhost:50051")
	cpuMillis := envInt("WORKER_CPU_MILLIS", 4000)
	memoryMB := envInt("WORKER_MEMORY_MB", 8192)
	gpuUnits := envInt("WORKER_GPU_UNITS", 0)

	hostname, err := os.Hostname()
	if err != nil {
		hostname = "unknown-worker"
	}
	if v := os.Getenv("WORKER_NAME"); v != "" {
		hostname = v
	}

	conn, err := grpc.NewClient(schedulerAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("failed to dial scheduler at %s: %v", schedulerAddr, err)
	}
	defer conn.Close()
	client := schedulerpb.NewSchedulerWorkerClient(conn)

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
		runTask(ctx, client, workerID, assignment)
	}
}

func runTask(ctx context.Context, client schedulerpb.SchedulerWorkerClient, workerID string, a *schedulerpb.TaskAssignment) {
	log.Printf("received task %s (%s), attempt %d: %s", a.GetTaskId(), a.GetTaskKey(), a.GetAttemptNo(), a.GetCommand())

	if _, err := client.ReportStarted(ctx, &schedulerpb.ReportStartedRequest{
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
	go renewLeaseLoop(ctx, client, workerID, a.GetTaskId(), stopRenewal)
	defer close(stopRenewal)

	cmd := exec.CommandContext(runCtx, "sh", "-c", a.GetCommand())
	output, runErr := cmd.CombinedOutput()
	logOutput(a.GetTaskId(), output)

	if runErr != nil {
		exitCode := int32(-1)
		if exitErr, ok := runErr.(*exec.ExitError); ok {
			exitCode = int32(exitErr.ExitCode())
		}
		if _, err := client.ReportFailed(ctx, &schedulerpb.ReportFailedRequest{
			WorkerId:      workerID,
			TaskId:        a.GetTaskId(),
			FailureReason: runErr.Error(),
			ExitCode:      exitCode,
		}); err != nil {
			log.Printf("ReportFailed failed for task %s: %v", a.GetTaskId(), err)
		}
		return
	}

	if _, err := client.ReportCompleted(ctx, &schedulerpb.ReportCompletedRequest{
		WorkerId: workerID,
		TaskId:   a.GetTaskId(),
		ExitCode: 0,
	}); err != nil {
		log.Printf("ReportCompleted failed for task %s: %v", a.GetTaskId(), err)
	}
}

// logOutput streams the task's combined stdout/stderr to this process's own
// log. Shipping it to object storage instead is Milestone 6.
func logOutput(taskID string, output []byte) {
	if len(output) == 0 {
		return
	}
	io.WriteString(log.Writer(), "["+taskID+"] "+string(output)+"\n")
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
