// Package artifactstore handles user-uploaded task binaries in
// S3-compatible object storage (MinIO in local/self-hosted deployments).
// The actual upload bytes never flow through this service: the API server
// only hands out a presigned PUT URL (PresignUpload), and the client PUTs
// directly to MinIO with it. This package's other half, used by the worker,
// fetches and checksum-verifies an already-uploaded object (Fetch).
package artifactstore

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
)

type Store struct {
	client *minio.Client
}

func New(endpoint, accessKey, secretKey string, useSSL bool) (*Store, error) {
	client, err := minio.New(endpoint, &minio.Options{
		Creds:  credentials.NewStaticV4(accessKey, secretKey, ""),
		Secure: useSSL,
		// Without a fixed region, PresignedPutObject calls GetBucketLocation
		// against endpoint to determine one — a real network round trip that
		// fails when this client's endpoint isn't actually reachable from
		// here (e.g. apiserver's public-facing presign client, deliberately
		// pointed at an address only external uploaders can reach). This is
		// a single-region MinIO deployment, so pinning a region sidesteps
		// that lookup entirely — presigning becomes pure local signing.
		Region: "us-east-1",
	})
	if err != nil {
		return nil, fmt.Errorf("create minio client: %w", err)
	}
	return &Store{client: client}, nil
}

// ErrChecksumMismatch distinguishes a corrupted/tampered fetch from any
// other fetch failure, so callers can report a distinct failure reason.
type ErrChecksumMismatch struct {
	URI      string
	Expected string
	Actual   string
}

func (e *ErrChecksumMismatch) Error() string {
	return fmt.Sprintf("checksum mismatch for %s: expected %s, got %s", e.URI, e.Expected, e.Actual)
}

// Fetch downloads the object at uri (format: s3://bucket/key) and verifies
// its SHA-256 against expectedSHA256 (hex-encoded) before returning it. A
// mismatch returns *ErrChecksumMismatch specifically, so callers can tell
// "fetched but untrustworthy" apart from "couldn't fetch at all."
func (s *Store) Fetch(ctx context.Context, uri, expectedSHA256 string) ([]byte, error) {
	bucket, key, err := parseS3URI(uri)
	if err != nil {
		return nil, err
	}

	obj, err := s.client.GetObject(ctx, bucket, key, minio.GetObjectOptions{})
	if err != nil {
		return nil, fmt.Errorf("get object %s: %w", uri, err)
	}
	defer obj.Close()

	data, err := io.ReadAll(obj)
	if err != nil {
		return nil, fmt.Errorf("read object %s: %w", uri, err)
	}

	sum := sha256.Sum256(data)
	actual := hex.EncodeToString(sum[:])
	if !strings.EqualFold(actual, expectedSHA256) {
		return nil, &ErrChecksumMismatch{URI: uri, Expected: expectedSHA256, Actual: actual}
	}

	return data, nil
}

// FetchUnverified downloads the object at uri (format: s3://bucket/key)
// without checksum-verifying it. Used for source fetched by the generator:
// unlike Fetch's binary_uri (which crosses into the worker's execution trust
// boundary and is pinned by design), a task's file_uri trust is already
// scoped to "the same submitter who owns the job."
func (s *Store) FetchUnverified(ctx context.Context, uri string) ([]byte, error) {
	bucket, key, err := parseS3URI(uri)
	if err != nil {
		return nil, err
	}

	obj, err := s.client.GetObject(ctx, bucket, key, minio.GetObjectOptions{})
	if err != nil {
		return nil, fmt.Errorf("get object %s: %w", uri, err)
	}
	defer obj.Close()

	data, err := io.ReadAll(obj)
	if err != nil {
		return nil, fmt.Errorf("read object %s: %w", uri, err)
	}
	return data, nil
}

// Put uploads data to bucket/key directly, returning its s3://bucket/key
// reference. Unlike PresignUpload (for a browser/CLI client putting bytes
// straight to MinIO), this is for a backend service — the generator — that
// already holds the bytes in memory, where a presigned URL would just add a
// self-directed HTTP hop.
func (s *Store) Put(ctx context.Context, bucket, key string, data []byte) (string, error) {
	_, err := s.client.PutObject(ctx, bucket, key, bytes.NewReader(data), int64(len(data)), minio.PutObjectOptions{})
	if err != nil {
		return "", fmt.Errorf("put object %s/%s: %w", bucket, key, err)
	}
	return ObjectURI(bucket, key), nil
}

// EnsureBucket creates bucket if it doesn't already exist. Called once at
// startup by whichever service owns upload (the API server), not by the
// worker, which only ever reads.
func (s *Store) EnsureBucket(ctx context.Context, bucket string) error {
	exists, err := s.client.BucketExists(ctx, bucket)
	if err != nil {
		return fmt.Errorf("check bucket %q: %w", bucket, err)
	}
	if !exists {
		if err := s.client.MakeBucket(ctx, bucket, minio.MakeBucketOptions{}); err != nil {
			return fmt.Errorf("create bucket %q: %w", bucket, err)
		}
	}
	return nil
}

// PresignUpload returns a time-limited URL the caller can PUT the object's
// raw bytes to directly — the bytes never pass through this service. key is
// chosen by the caller (typically a random/content-addressed name) so the
// resulting s3://bucket/key is known before the upload even happens.
func (s *Store) PresignUpload(ctx context.Context, bucket, key string, expiry time.Duration) (string, error) {
	u, err := s.client.PresignedPutObject(ctx, bucket, key, expiry)
	if err != nil {
		return "", fmt.Errorf("presign upload for %s/%s: %w", bucket, key, err)
	}
	return u.String(), nil
}

// ObjectURI builds the s3://bucket/key reference a client should submit as
// a task's binary_uri once its presigned upload completes.
func ObjectURI(bucket, key string) string {
	return "s3://" + bucket + "/" + key
}

func parseS3URI(uri string) (bucket, key string, err error) {
	const prefix = "s3://"
	if !strings.HasPrefix(uri, prefix) {
		return "", "", fmt.Errorf("invalid artifact URI %q: must start with %s", uri, prefix)
	}
	rest := strings.TrimPrefix(uri, prefix)
	parts := strings.SplitN(rest, "/", 2)
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		return "", "", fmt.Errorf("invalid artifact URI %q: expected s3://bucket/key", uri)
	}
	return parts[0], parts[1], nil
}
