package main

import (
	"context"
	"log"
	"net"
	"os"
	"time"

	"google.golang.org/grpc"

	"github.com/nasifhossain/job-scheduler/internal/grpcserver"
	"github.com/nasifhossain/job-scheduler/internal/schedulerpb"
	"github.com/nasifhossain/job-scheduler/internal/store/postgres"
	"github.com/nasifhossain/job-scheduler/internal/store/redisstore"
)

func main() {
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		dsn = "postgres://scheduler:scheduler@localhost:5432/job_scheduler?sslmode=disable"
	}
	redisAddr := os.Getenv("REDIS_ADDR")
	if redisAddr == "" {
		redisAddr = "localhost:6379"
	}
	grpcAddr := os.Getenv("SCHEDULER_GRPC_ADDR")
	if grpcAddr == "" {
		grpcAddr = ":50051"
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	store, err := postgres.New(ctx, dsn)
	cancel()
	if err != nil {
		log.Fatalf("failed to connect to postgres: %v", err)
	}
	defer store.Close()

	ctx, cancel = context.WithTimeout(context.Background(), 5*time.Second)
	queue, err := redisstore.New(ctx, redisAddr)
	cancel()
	if err != nil {
		log.Fatalf("failed to connect to redis: %v", err)
	}
	defer queue.Close()

	reconcile(store, queue)

	srv := grpcserver.New(store, queue)

	lis, err := net.Listen("tcp", grpcAddr)
	if err != nil {
		log.Fatalf("failed to listen on %s: %v", grpcAddr, err)
	}
	grpcSrv := grpc.NewServer()
	schedulerpb.RegisterSchedulerWorkerServer(grpcSrv, srv)

	go dispatchLoop(srv, queue)
	go buildDispatchLoop(srv, queue)
	go sweepLoop(srv)
	go retryPromoteLoop(srv)

	log.Printf("scheduler gRPC server listening on %s", grpcAddr)
	if err := grpcSrv.Serve(lis); err != nil {
		log.Fatal(err)
	}
}

// reconcile rebuilds the Redis ready queue from Postgres, the durable source
// of truth. This is what lets the scheduler restart without losing track of
// runnable work, even if Redis itself was flushed or lost entirely.
func reconcile(store *postgres.Store, queue *redisstore.Queue) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	tasks, err := store.ListReadyTasks(ctx)
	if err != nil {
		log.Fatalf("failed to list ready tasks for reconciliation: %v", err)
	}
	for _, t := range tasks {
		if err := queue.EnqueueReady(ctx, t.ID, t.Priority); err != nil {
			log.Printf("reconcile: failed to enqueue task %s: %v", t.ID, err)
		}
	}
	log.Printf("reconciled %d ready task(s) into the queue", len(tasks))

	buildTasks, err := store.ListTasksByStatus(ctx, "AWAITING_BUILD")
	if err != nil {
		log.Fatalf("failed to list awaiting-build tasks for reconciliation: %v", err)
	}
	for _, t := range buildTasks {
		if err := queue.EnqueueBuildReady(ctx, t.ID, t.Priority); err != nil {
			log.Printf("reconcile: failed to enqueue build task %s: %v", t.ID, err)
		}
	}
	log.Printf("reconciled %d awaiting-build task(s) into the build queue", len(buildTasks))
}

// sweepLoop periodically checks RUNNING tasks against their Redis leases and
// recovers any whose lease expired without renewal.
func sweepLoop(srv *grpcserver.Server) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for range ticker.C {
		srv.SweepExpiredLeases(context.Background())
		srv.SweepExpiredBuildLeases(context.Background())
	}
}

// retryPromoteLoop periodically flips RETRYING tasks whose backoff has
// elapsed back to READY and re-enqueues them.
func retryPromoteLoop(srv *grpcserver.Server) {
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()
	for range ticker.C {
		srv.PromoteDueRetries(context.Background())
	}
}

// dispatchLoop blocks on the ready queue and hands each task off to Dispatch.
func dispatchLoop(srv *grpcserver.Server, queue *redisstore.Queue) {
	ctx := context.Background()
	for {
		taskID, ok, err := queue.BlockingPopReady(ctx, 5*time.Second)
		if err != nil {
			log.Printf("dispatch loop: pop error: %v", err)
			time.Sleep(time.Second)
			continue
		}
		if !ok {
			continue
		}
		if err := srv.Dispatch(ctx, taskID); err != nil {
			log.Printf("dispatch loop: %v", err)
		}
	}
}

// buildDispatchLoop blocks on the build-ready queue and hands each task off
// to BuildDispatch, mirroring dispatchLoop for the compile-first path.
func buildDispatchLoop(srv *grpcserver.Server, queue *redisstore.Queue) {
	ctx := context.Background()
	for {
		taskID, ok, err := queue.BlockingPopBuildReady(ctx, 5*time.Second)
		if err != nil {
			log.Printf("build dispatch loop: pop error: %v", err)
			time.Sleep(time.Second)
			continue
		}
		if !ok {
			continue
		}
		if err := srv.BuildDispatch(ctx, taskID); err != nil {
			log.Printf("build dispatch loop: %v", err)
		}
	}
}
