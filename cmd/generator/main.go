package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"log"
	"os"
	"strconv"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/nasifhossain/job-scheduler/internal/artifactstore"
	"github.com/nasifhossain/job-scheduler/internal/buildrunner"
	"github.com/nasifhossain/job-scheduler/internal/schedulerpb"
)

type generator struct {
	client    schedulerpb.SchedulerWorkerClient
	runner    *buildrunner.Runner
	artifacts *artifactstore.Store
	bucket    string
}

func main() {
	schedulerAddr := envOr("SCHEDULER_GRPC_ADDR", "localhost:50051")
	maxConcurrentBuilds := envInt("GENERATOR_MAX_CONCURRENT_BUILDS", 2)
	targetPlatform := envOr("GENERATOR_TARGET_PLATFORM", "linux/amd64")

	hostname, err := os.Hostname()
	if err != nil {
		hostname = "unknown-generator"
	}
	if v := os.Getenv("GENERATOR_NAME"); v != "" {
		hostname = v
	}

	runner, err := buildrunner.New(targetPlatform)
	if err != nil {
		log.Fatalf("failed to create docker build runner: %v", err)
	}
	defer runner.Close()

	endpoint := os.Getenv("MINIO_ENDPOINT")
	if endpoint == "" {
		log.Fatalf("MINIO_ENDPOINT is required: the generator has nowhere to fetch source from or upload binaries to")
	}
	artifacts, err := artifactstore.New(endpoint,
		envOr("MINIO_ACCESS_KEY", "minioadmin"),
		envOr("MINIO_SECRET_KEY", "minioadmin"),
		envInt("MINIO_USE_SSL", 0) != 0,
	)
	if err != nil {
		log.Fatalf("failed to set up artifact store for %s: %v", endpoint, err)
	}
	// Same bucket the API server presigns source/binary uploads into
	// (MINIO_ARTIFACT_BUCKET in cmd/apiserver) — the generator downloads a
	// task's file_uri from here and uploads the resulting binary_uri back
	// into it.
	bucket := envOr("MINIO_ARTIFACT_BUCKET", "task-binaries")
	if err := artifacts.EnsureBucket(context.Background(), bucket); err != nil {
		log.Fatalf("failed to ensure bucket %q: %v", bucket, err)
	}

	conn, err := grpc.NewClient(schedulerAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("failed to dial scheduler at %s: %v", schedulerAddr, err)
	}
	defer conn.Close()
	client := schedulerpb.NewSchedulerWorkerClient(conn)

	g := &generator{client: client, runner: runner, artifacts: artifacts, bucket: bucket}

	ctx := context.Background()

	regResp, err := client.RegisterBuilder(ctx, &schedulerpb.RegisterBuilderRequest{Hostname: hostname})
	if err != nil {
		log.Fatalf("failed to register with scheduler: %v", err)
	}
	builderID := regResp.GetBuilderId()
	log.Printf("registered as builder %s (%s), target platform %s", builderID, hostname, targetPlatform)

	stream, err := client.ClaimBuild(ctx, &schedulerpb.ClaimBuildRequest{
		BuilderId:           builderID,
		MaxConcurrentBuilds: int32(maxConcurrentBuilds),
	})
	if err != nil {
		log.Fatalf("failed to open claim-build stream: %v", err)
	}

	for {
		assignment, err := stream.Recv()
		if err != nil {
			log.Fatalf("claim-build stream closed: %v", err)
		}
		go g.runBuild(ctx, builderID, assignment)
	}
}

func (g *generator) runBuild(ctx context.Context, builderID string, a *schedulerpb.BuildAssignment) {
	log.Printf("received build task %s (%s), language %s", a.GetTaskId(), a.GetTaskKey(), a.GetLanguage())

	fail := func(reason string, buildLog []byte) {
		logURI := g.uploadLog(ctx, a.GetTaskId(), buildLog)
		if _, err := g.client.ReportBuildFailed(ctx, &schedulerpb.ReportBuildFailedRequest{
			BuilderId:     builderID,
			TaskId:        a.GetTaskId(),
			FailureReason: reason,
			BuildLogUri:   logURI,
		}); err != nil {
			log.Printf("ReportBuildFailed failed for task %s: %v", a.GetTaskId(), err)
		}
	}

	stopRenewal := make(chan struct{})
	go renewLeaseLoop(ctx, g.client, builderID, a.GetTaskId(), stopRenewal)
	defer close(stopRenewal)

	source, err := g.artifacts.FetchUnverified(ctx, a.GetFileUri())
	if err != nil {
		fail("fetch source: "+err.Error(), nil)
		return
	}

	buildCtx, cancel := context.WithTimeout(ctx, 20*time.Minute)
	defer cancel()
	result, err := g.runner.Build(buildCtx, a.GetLanguage(), source)
	if err != nil {
		var buildLog []byte
		if result != nil {
			buildLog = result.Log
		}
		fail(err.Error(), buildLog)
		return
	}

	sum := sha256.Sum256(result.Binary)
	sha := hex.EncodeToString(sum[:])
	key := fmt.Sprintf("binaries/%s/%s", a.GetTaskId(), sha)
	binaryURI, err := g.artifacts.Put(ctx, g.bucket, key, result.Binary)
	if err != nil {
		fail("upload binary: "+err.Error(), result.Log)
		return
	}
	logURI := g.uploadLog(ctx, a.GetTaskId(), result.Log)

	if _, err := g.client.ReportBuildCompleted(ctx, &schedulerpb.ReportBuildCompletedRequest{
		BuilderId:    builderID,
		TaskId:       a.GetTaskId(),
		BinaryUri:    binaryURI,
		BinarySha256: sha,
		BuildLogUri:  logURI,
		Image:        buildrunner.ExecImage(a.GetLanguage()),
	}); err != nil {
		log.Printf("ReportBuildCompleted failed for task %s: %v", a.GetTaskId(), err)
	}
}

// uploadLog ships the compile step's captured stdout/stderr to object
// storage, and always echoes it to this generator's own log stream — the
// local copy is free and useful for debugging even when the durable copy
// exists (or upload itself fails).
func (g *generator) uploadLog(ctx context.Context, taskID string, output []byte) string {
	if len(output) > 0 {
		log.Printf("[%s] build output: %s", taskID, output)
	}
	if len(output) == 0 {
		return ""
	}
	key := fmt.Sprintf("build-logs/%s.log", taskID)
	uploadCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	uri, err := g.artifacts.Put(uploadCtx, g.bucket, key, output)
	if err != nil {
		log.Printf("failed to upload build log for task %s: %v", taskID, err)
		return ""
	}
	return uri
}

// renewLeaseLoop mirrors the worker's — same RenewLease RPC, just called
// with this builder's own id as the owner.
func renewLeaseLoop(ctx context.Context, client schedulerpb.SchedulerWorkerClient, builderID, taskID string, stop <-chan struct{}) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
			resp, err := client.RenewLease(ctx, &schedulerpb.RenewLeaseRequest{WorkerId: builderID, TaskId: taskID})
			if err != nil {
				log.Printf("lease renewal failed for build task %s: %v", taskID, err)
				continue
			}
			if !resp.GetGranted() {
				log.Printf("WARNING: lease for build task %s no longer granted to this builder", taskID)
			}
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
