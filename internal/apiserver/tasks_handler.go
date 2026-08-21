package apiserver

import (
	"errors"
	"net/http"

	"github.com/google/uuid"
	"github.com/nasifhossain/job-scheduler/internal/store/postgres"
)

// requireJob validates the job_id path param and confirms the job exists.
// Returns false (having already written a response) if the request should stop here.
func (s *Server) requireJob(w http.ResponseWriter, r *http.Request) (string, bool) {
	jobID := r.PathValue("job_id")
	if _, err := uuid.Parse(jobID); err != nil {
		writeError(w, http.StatusBadRequest, "invalid job_id")
		return "", false
	}
	if _, err := s.store.GetJob(r.Context(), jobID); errors.Is(err, postgres.ErrNotFound) {
		writeError(w, http.StatusNotFound, "job not found")
		return "", false
	} else if err != nil {
		writeError(w, http.StatusInternalServerError, "failed to load job: "+err.Error())
		return "", false
	}
	return jobID, true
}

func (s *Server) handleListTasks(w http.ResponseWriter, r *http.Request) {
	jobID, ok := s.requireJob(w, r)
	if !ok {
		return
	}

	tasks, err := s.store.ListTasksByJob(r.Context(), jobID)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "failed to list tasks: "+err.Error())
		return
	}

	resp := make([]taskResponse, len(tasks))
	for i := range tasks {
		resp[i] = toTaskResponse(&tasks[i])
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleGetTask(w http.ResponseWriter, r *http.Request) {
	jobID, ok := s.requireJob(w, r)
	if !ok {
		return
	}
	taskKey := r.PathValue("task_key")

	task, err := s.store.GetTaskByKey(r.Context(), jobID, taskKey)
	if errors.Is(err, postgres.ErrNotFound) {
		writeError(w, http.StatusNotFound, "task not found")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "failed to load task: "+err.Error())
		return
	}

	attempts, err := s.store.ListAttempts(r.Context(), task.ID)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "failed to load attempts: "+err.Error())
		return
	}

	attemptsResp := make([]attemptResponse, len(attempts))
	for i := range attempts {
		attemptsResp[i] = toAttemptResponse(&attempts[i])
	}

	writeJSON(w, http.StatusOK, taskDetailResponse{
		taskResponse: toTaskResponse(task),
		Attempts:     attemptsResp,
	})
}

func (s *Server) handleListAttempts(w http.ResponseWriter, r *http.Request) {
	jobID, ok := s.requireJob(w, r)
	if !ok {
		return
	}
	taskKey := r.PathValue("task_key")

	task, err := s.store.GetTaskByKey(r.Context(), jobID, taskKey)
	if errors.Is(err, postgres.ErrNotFound) {
		writeError(w, http.StatusNotFound, "task not found")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "failed to load task: "+err.Error())
		return
	}

	attempts, err := s.store.ListAttempts(r.Context(), task.ID)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "failed to list attempts: "+err.Error())
		return
	}

	resp := make([]attemptResponse, len(attempts))
	for i := range attempts {
		resp[i] = toAttemptResponse(&attempts[i])
	}
	writeJSON(w, http.StatusOK, resp)
}
