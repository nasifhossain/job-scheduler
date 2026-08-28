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
		accessKey := envOr("MINIO_ACCESS_KEY", "minioadmin")
		secretKey := envOr("MINIO_SECRET_KEY", "minioadmin")
		useSSL := os.Getenv("MINIO_USE_SSL") == "1"

		admin, err := artifactstore.New(endpoint, accessKey, secretKey, useSSL)
		if err != nil {
			log.Fatalf("failed to set up artifact store for %s: %v", endpoint, err)
		}
		bucket := envOr("MINIO_ARTIFACT_BUCKET", "task-binaries")
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		err = admin.EnsureBucket(ctx, bucket)
		cancel()
		if err != nil {
			log.Fatalf("failed to ensure artifact bucket %q: %v", bucket, err)
		}

		// Presigned upload URLs are SigV4-signed against whatever endpoint
		// constructs them — the client's Host header must match exactly what
		// was signed, or MinIO rejects it with SignatureDoesNotMatch. That
		// endpoint is MINIO_ENDPOINT (e.g. "minio:9000", reachable from
		// apiserver's own container for EnsureBucket above) only if the
		// uploading client is on the same compose network too; when it's an
		// external client instead (a developer's machine, a browser, this
		// repo's cmd/e2etest and cmd/smoketest), it needs the address *that
		// client* can resolve — MINIO_PUBLIC_ENDPOINT, defaulting to
		// MINIO_ENDPOINT when everything really is on one network. Signing
		// doesn't require connectivity to this endpoint, so it's safe to
		// point it somewhere apiserver itself can't reach.
		publicEndpoint := envOr("MINIO_PUBLIC_ENDPOINT", endpoint)
		presigner := admin
		if publicEndpoint != endpoint {
			presigner, err = artifactstore.New(publicEndpoint, accessKey, secretKey, useSSL)
			if err != nil {
				log.Fatalf("failed to set up public artifact store for %s: %v", publicEndpoint, err)
			}
		}
		srv = srv.WithArtifacts(presigner, bucket)
		log.Printf("artifact upload: presigning uploads into bucket %q for %s (bucket managed via %s)", bucket, publicEndpoint, endpoint)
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
