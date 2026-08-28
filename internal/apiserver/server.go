// Package apiserver implements the client-facing REST control plane.
package apiserver

import (
	"net/http"

	"github.com/nasifhossain/job-scheduler/internal/artifactstore"
	"github.com/nasifhossain/job-scheduler/internal/store/postgres"
	"github.com/nasifhossain/job-scheduler/internal/store/redisstore"
)

type Server struct {
	store *postgres.Store
	queue *redisstore.Queue

	// artifacts and artifactBucket are nil/empty when MinIO isn't
	// configured for this apiserver — the presign endpoint reports 503
	// rather than the handler being unreachable, so the rest of the API
	// stays usable without object storage.
	artifacts      *artifactstore.Store
	artifactBucket string
}

func New(store *postgres.Store, queue *redisstore.Queue) *Server {
	return &Server{store: store, queue: queue}
}

// WithArtifacts enables POST /artifacts/upload-url. Optional — call it only
// when MinIO is configured; omit it and the endpoint reports 503.
func (s *Server) WithArtifacts(artifacts *artifactstore.Store, bucket string) *Server {
	s.artifacts = artifacts
	s.artifactBucket = bucket
	return s
}

// Routes registers job/task endpoints on the given mux.
func (s *Server) Routes(mux *http.ServeMux) {
	mux.HandleFunc("POST /jobs", s.handleCreateJob)
	mux.HandleFunc("GET /jobs", s.handleListJobs)
	mux.HandleFunc("GET /jobs/{job_id}", s.handleGetJob)
	mux.HandleFunc("GET /jobs/{job_id}/tasks", s.handleListTasks)
	mux.HandleFunc("GET /jobs/{job_id}/tasks/{task_key}", s.handleGetTask)
	mux.HandleFunc("GET /jobs/{job_id}/tasks/{task_key}/attempts", s.handleListAttempts)
	mux.HandleFunc("POST /artifacts/upload-url", s.handlePresignUpload)
}
