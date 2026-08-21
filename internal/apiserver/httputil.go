package apiserver

import (
	"encoding/json"
	"io"
	"net/http"
)

// readAndRebuffer reads the full request body, since it is both decoded into
// a Go struct and stored verbatim as the job's JSONB spec for audit/replay.
func readAndRebuffer(r *http.Request) ([]byte, error) {
	return io.ReadAll(r.Body)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

type errorResponse struct {
	Error string `json:"error"`
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, errorResponse{Error: msg})
}
