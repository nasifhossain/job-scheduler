package main

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"os"
	"time"

	"github.com/nasifhossain/job-scheduler/internal/apiserver"
	"github.com/nasifhossain/job-scheduler/internal/artifactstore"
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

	mux := http.NewServeMux()

	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]string{
			"status": "ok",
			"time":   time.Now().UTC().Format(time.RFC3339),
		})
	})

	srv := apiserver.New(store, queue)

	if endpoint := os.Getenv("MINIO_ENDPOINT"); endpoint != "" {
		artifacts, err := artifactstore.New(endpoint,
			envOr("MINIO_ACCESS_KEY", "minioadmin"),
			envOr("MINIO_SECRET_KEY", "minioadmin"),
			os.Getenv("MINIO_USE_SSL") == "1",
		)
		if err != nil {
			log.Fatalf("failed to set up artifact store for %s: %v", endpoint, err)
		}
		bucket := envOr("MINIO_ARTIFACT_BUCKET", "task-binaries")
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		err = artifacts.EnsureBucket(ctx, bucket)
		cancel()
		if err != nil {
			log.Fatalf("failed to ensure artifact bucket %q: %v", bucket, err)
		}
		srv = srv.WithArtifacts(artifacts, bucket)
		log.Printf("artifact upload: presigning uploads into bucket %q at %s", bucket, endpoint)
	} else {
		log.Printf("artifact upload: MINIO_ENDPOINT not set, POST /artifacts/upload-url will return 503")
	}

	srv.Routes(mux)

	addr := ":3000"
	log.Printf("api server listening on %s", addr)
	if err := http.ListenAndServe(addr, mux); err != nil {
		log.Fatal(err)
	}
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
