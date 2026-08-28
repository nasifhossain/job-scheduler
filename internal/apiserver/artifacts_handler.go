package apiserver

import (
	"encoding/json"
	"fmt"
	"net/http"
	"regexp"
	"time"

	"github.com/google/uuid"
	"github.com/nasifhossain/job-scheduler/internal/artifactstore"
)

const presignExpiry = 15 * time.Minute

type presignUploadRequest struct {
	// Filename is optional and cosmetic — it's appended to a generated
	// unique key so the resulting object name is still recognizable,
	// without letting the client pick (and collide on, or path-traverse
	// with) the key outright.
	Filename string `json:"filename"`
}

type presignUploadResponse struct {
	UploadURL    string `json:"upload_url"`
	ObjectURI    string `json:"object_uri"`
	ExpiresInSec int    `json:"expires_in_sec"`
}

var filenameSanitizePattern = regexp.MustCompile(`[^a-zA-Z0-9_.-]+`)

// handlePresignUpload hands back a time-limited URL the client PUTs their
// binary's raw bytes to directly in MinIO — those bytes never pass through
// this server. The client still computes and submits the SHA-256 themselves
// at job-submission time; presigning only solves "how do I get the file
// into object storage without shell/mc access," not integrity, which is
// what binary_sha256 on POST /jobs is for.
func (s *Server) handlePresignUpload(w http.ResponseWriter, r *http.Request) {
	if s.artifacts == nil {
		writeError(w, http.StatusServiceUnavailable, "artifact upload is not configured on this server")
		return
	}

	var req presignUploadRequest
	if r.ContentLength != 0 {
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeError(w, http.StatusBadRequest, "invalid JSON: "+err.Error())
			return
		}
	}

	key := uuid.NewString()
	if name := filenameSanitizePattern.ReplaceAllString(req.Filename, "-"); name != "" {
		key = key + "-" + name
	}

	uploadURL, err := s.artifacts.PresignUpload(r.Context(), s.artifactBucket, key, presignExpiry)
	if err != nil {
		writeError(w, http.StatusInternalServerError, fmt.Sprintf("failed to presign upload: %v", err))
		return
	}

	writeJSON(w, http.StatusOK, presignUploadResponse{
		UploadURL:    uploadURL,
		ObjectURI:    artifactstore.ObjectURI(s.artifactBucket, key),
		ExpiresInSec: int(presignExpiry.Seconds()),
	})
}
