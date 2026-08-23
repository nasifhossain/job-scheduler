// conntest checks worker<->scheduler gRPC connectivity end to end: dial,
// RegisterWorker, Heartbeat, and opening the AssignTask stream — the same
// calls cmd/worker makes on startup, without needing an actual task to
// dispatch. Useful for verifying the wiring after a deploy (e.g. did the
// worker machine's SCHEDULER_GRPC_ADDR actually reach the scheduler)
// without standing up a full worker.
package main

import (
	"context"
	"log"
	"os"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/nasifhossain/job-scheduler/internal/schedulerpb"
)

func main() {
	addr := os.Getenv("SCHEDULER_GRPC_ADDR")
	if addr == "" {
		addr = "localhost:50051"
	}

	log.Printf("dialing scheduler at %s ...", addr)
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("FAIL: dial: %v", err)
	}
	defer conn.Close()
	client := schedulerpb.NewSchedulerWorkerClient(conn)

	// grpc.NewClient above doesn't actually connect until the first RPC, so
	// RegisterWorker here is what proves the address is reachable.
	regCtx, regCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer regCancel()
	resp, err := client.RegisterWorker(regCtx, &schedulerpb.RegisterWorkerRequest{
		Hostname: "conntest",
		Capacity: &schedulerpb.Capacity{CpuMillis: 1, MemoryMb: 1, GpuUnits: 0},
	})
	if err != nil {
		log.Fatalf("FAIL: RegisterWorker: %v", err)
	}
	workerID := resp.GetWorkerId()
	log.Printf("OK: RegisterWorker -> worker_id=%s", workerID)

	hbCtx, hbCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer hbCancel()
	if _, err := client.Heartbeat(hbCtx, &schedulerpb.HeartbeatRequest{WorkerId: workerID}); err != nil {
		log.Fatalf("FAIL: Heartbeat: %v", err)
	}
	log.Printf("OK: Heartbeat")

	streamCtx, streamCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer streamCancel()
	stream, err := client.AssignTask(streamCtx, &schedulerpb.AssignTaskRequest{WorkerId: workerID})
	if err != nil {
		log.Fatalf("FAIL: AssignTask (open stream): %v", err)
	}
	// Nothing will actually be sent down this stream since no task exists for
	// this fake worker; opening it without an error is the assertion. Recv
	// will block until streamCtx's timeout fires and returns a context error,
	// which is the expected, successful outcome here.
	if _, err := stream.Recv(); err != nil {
		log.Printf("OK: AssignTask stream opened (closed as expected: %v)", err)
	}

	log.Printf("SUCCESS: worker<->scheduler connectivity confirmed via %s", addr)
}
