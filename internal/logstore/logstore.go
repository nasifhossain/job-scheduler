// Package logstore uploads task execution logs to S3-compatible object
// storage (MinIO in local/self-hosted deployments) and hands back a URI to
// record in task_attempts.log_uri.
package logstore

import (
	"bytes"
	"context"
	"fmt"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
)

type Store struct {
	client *minio.Client
	bucket string
}

func New(ctx context.Context, endpoint, accessKey, secretKey, bucket string, useSSL bool) (*Store, error) {
	client, err := minio.New(endpoint, &minio.Options{
		Creds:  credentials.NewStaticV4(accessKey, secretKey, ""),
		Secure: useSSL,
	})
	if err != nil {
		return nil, fmt.Errorf("create minio client: %w", err)
	}

	exists, err := client.BucketExists(ctx, bucket)
	if err != nil {
		return nil, fmt.Errorf("check bucket %q: %w", bucket, err)
	}
	if !exists {
		if err := client.MakeBucket(ctx, bucket, minio.MakeBucketOptions{}); err != nil {
			return nil, fmt.Errorf("create bucket %q: %w", bucket, err)
		}
	}

	return &Store{client: client, bucket: bucket}, nil
}

// UploadLog stores one task attempt's combined stdout/stderr and returns an
// s3://bucket/key URI identifying it — not a browser link, just a durable
// reference for task_attempts.log_uri and later retrieval.
func (s *Store) UploadLog(ctx context.Context, taskID string, attemptNo int32, output []byte) (string, error) {
	key := fmt.Sprintf("%s/attempt-%d.log", taskID, attemptNo)
	_, err := s.client.PutObject(ctx, s.bucket, key, bytes.NewReader(output), int64(len(output)),
		minio.PutObjectOptions{ContentType: "text/plain"})
	if err != nil {
		return "", fmt.Errorf("upload log for task %s attempt %d: %w", taskID, attemptNo, err)
	}
	return fmt.Sprintf("s3://%s/%s", s.bucket, key), nil
}
