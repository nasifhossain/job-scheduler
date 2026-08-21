// Package apiserver implements the client-facing REST control plane.
package apiserver

import (
	"net/http"

	"github.com/nasifhossain/job-scheduler/internal/store/postgres"
	"github.com/nasifhossain/job-scheduler/internal/store/redisstore"
)

type Server struct {
	store *postgres.Store
	queue *redisstore.Queue
}

func New(store *postgres.Store, queue *redisstore.Queue) *Server {
	return &Server{store: store, queue: queue}
}

// Routes registers job/task endpoints on the given mux.
func (s *Server) Routes(mux *http.ServeMux) {
	mux.HandleFunc("POST /jobs", s.handleCreateJob)
	mux.HandleFunc("GET /jobs", s.handleListJobs)
	mux.HandleFunc("GET /jobs/{job_id}", s.handleGetJob)
	mux.HandleFunc("GET /jobs/{job_id}/tasks", s.handleListTasks)
	mux.HandleFunc("GET /jobs/{job_id}/tasks/{task_key}", s.handleGetTask)
	mux.HandleFunc("GET /jobs/{job_id}/tasks/{task_key}/attempts", s.handleListAttempts)
}
