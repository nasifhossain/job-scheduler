package apiserver

import (
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"regexp"
	"strconv"
	"strings"

	"github.com/google/uuid"
	"github.com/nasifhossain/job-scheduler/internal/dag"
	"github.com/nasifhossain/job-scheduler/internal/store/postgres"
)

var sha256HexPattern = regexp.MustCompile(`^[0-9a-fA-F]{64}$`)

// allowedLanguages are the source languages the generator service knows how
// to compile/bundle into a binary_uri.
var allowedLanguages = map[string]bool{
	"c": true, "cpp": true, "java": true, "javascript": true, "python": true, "go": true,
}

func (s *Server) handleCreateJob(w http.ResponseWriter, r *http.Request) {
	body, err := readAndRebuffer(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, "failed to read request body")
		return
	}

	var req createJobRequest
	if err := json.Unmarshal(body, &req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON: "+err.Error())
		return
	}

	if req.Name == "" {
		writeError(w, http.StatusBadRequest, "name is required")
		return
	}
	if len(req.Tasks) == 0 {
		writeError(w, http.StatusBadRequest, "tasks must not be empty")
		return
	}

	specs := make([]dag.TaskSpec, len(req.Tasks))
	for i, t := range req.Tasks {
		specs[i] = dag.TaskSpec{Key: t.TaskKey, DependsOn: t.DependsOn}
	}
	if err := dag.Validate(specs); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	inputs := make([]postgres.TaskInput, len(req.Tasks))
	for i, t := range req.Tasks {
		sources := 0
		if t.Command != "" {
			sources++
		}
		if t.BinaryURI != "" {
			sources++
		}
		if t.FileURI != "" {
			sources++
		}
		if sources == 0 {
			writeError(w, http.StatusBadRequest, fmt.Sprintf("task %q: exactly one of command, binary_uri, or file_uri is required", t.TaskKey))
			return
		}
		if sources > 1 {
			writeError(w, http.StatusBadRequest, fmt.Sprintf("task %q: command, binary_uri, and file_uri are mutually exclusive", t.TaskKey))
			return
		}
		if t.BinaryURI != "" {
			if t.BinarySHA256 == "" {
				writeError(w, http.StatusBadRequest, fmt.Sprintf("task %q: binary_sha256 is required alongside binary_uri", t.TaskKey))
				return
			}
			if !sha256HexPattern.MatchString(t.BinarySHA256) {
				writeError(w, http.StatusBadRequest, fmt.Sprintf("task %q: binary_sha256 must be a 64-character hex string", t.TaskKey))
				return
			}
			if !strings.HasPrefix(t.BinaryURI, "s3://") {
				writeError(w, http.StatusBadRequest, fmt.Sprintf("task %q: binary_uri must be an s3://bucket/key reference", t.TaskKey))
				return
			}
		}
		if t.FileURI != "" {
			if !strings.HasPrefix(t.FileURI, "s3://") {
				writeError(w, http.StatusBadRequest, fmt.Sprintf("task %q: file_uri must be an s3://bucket/key reference", t.TaskKey))
				return
			}
			if !allowedLanguages[t.Language] {
				writeError(w, http.StatusBadRequest, fmt.Sprintf("task %q: language must be one of c, cpp, java, javascript, python, go", t.TaskKey))
				return
			}
		}
		if t.CPUMillis <= 0 || t.MemoryMB <= 0 {
			writeError(w, http.StatusBadRequest, fmt.Sprintf("task %q: cpu_millis and memory_mb must be positive", t.TaskKey))
			return
		}
		if t.TimeoutSec <= 0 {
			writeError(w, http.StatusBadRequest, fmt.Sprintf("task %q: timeout_sec must be positive", t.TaskKey))
			return
		}
		priority := t.Priority
		if priority == 0 {
			priority = 50
		}
		inputs[i] = postgres.TaskInput{
			TaskKey:      t.TaskKey,
			Command:      t.Command,
			DependsOn:    t.DependsOn,
			Priority:     priority,
			CPUMillis:    t.CPUMillis,
			MemoryMB:     t.MemoryMB,
			GPUUnits:     t.GPUUnits,
			TimeoutSec:   t.TimeoutSec,
			MaxRetries:   t.MaxRetries,
			Image:        t.Image,
			BinaryURI:    t.BinaryURI,
			BinarySHA256: t.BinarySHA256,
			FileURI:      t.FileURI,
			Language:     t.Language,
		}
	}

	jobID, created, err := s.store.CreateJob(r.Context(), req.Name, req.SubmittedBy, body, inputs)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "failed to create job: "+err.Error())
		return
	}

	for _, t := range created {
		switch t.Status {
		case "READY":
			if err := s.queue.EnqueueReady(r.Context(), t.ID, t.Priority); err != nil {
				// Postgres is the source of truth and the task is already durably
				// READY; a rebuild pass can recover a missed enqueue later, so this
				// is logged rather than failing the request.
				log.Printf("enqueue task %s: %v", t.ID, err)
			}
		case "AWAITING_BUILD":
			if err := s.queue.EnqueueBuildReady(r.Context(), t.ID, t.Priority); err != nil {
				// Same reasoning as above: durably AWAITING_BUILD in Postgres
				// already, a rebuild pass recovers a missed enqueue later.
				log.Printf("enqueue build task %s: %v", t.ID, err)
			}
		}
	}

	job, err := s.store.GetJob(r.Context(), jobID)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "job created but failed to load: "+err.Error())
		return
	}
	writeJSON(w, http.StatusCreated, toJobResponse(job))
}

func (s *Server) handleListJobs(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	status := q.Get("status")

	limit := 50
	if v := q.Get("limit"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 && n <= 200 {
			limit = n
		}
	}
	offset := 0
	if v := q.Get("offset"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n >= 0 {
			offset = n
		}
	}

	jobs, err := s.store.ListJobs(r.Context(), status, limit, offset)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "failed to list jobs: "+err.Error())
		return
	}

	resp := make([]jobResponse, len(jobs))
	for i := range jobs {
		resp[i] = toJobResponse(&jobs[i])
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleGetJob(w http.ResponseWriter, r *http.Request) {
	jobID := r.PathValue("job_id")
	if _, err := uuid.Parse(jobID); err != nil {
		writeError(w, http.StatusBadRequest, "invalid job_id")
		return
	}

	job, err := s.store.GetJob(r.Context(), jobID)
	if errors.Is(err, postgres.ErrNotFound) {
		writeError(w, http.StatusNotFound, "job not found")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "failed to load job: "+err.Error())
		return
	}

	counts, err := s.store.TaskStatusCounts(r.Context(), jobID)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "failed to load task summary: "+err.Error())
		return
	}
	total := 0
	for _, n := range counts {
		total += n
	}

	writeJSON(w, http.StatusOK, jobDetailResponse{
		jobResponse: toJobResponse(job),
		TotalTasks:  total,
		TaskSummary: counts,
	})
}
