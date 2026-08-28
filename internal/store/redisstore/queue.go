// Package redisstore holds the fast, rebuildable scheduling state — the
// ready queue today, leases and heartbeats in later milestones. Postgres
// stays authoritative; every key here must be reconstructible from it.
package redisstore

import (
	"context"
	"time"

	"github.com/redis/go-redis/v9"
)

// readyKey is a single global sorted set for all ready tasks, scored by a
// composite of priority and enqueue time — see Score for the ordering.
const readyKey = "ready"

// buildReadyKey is the build-queue counterpart of readyKey: tasks that need
// compiling before they're runnable. Kept as its own sorted set rather than
// sharing readyKey, since a build-ready task and an execution-ready task are
// consumed by different dispatch loops (BuildDispatch vs Dispatch).
const buildReadyKey = "build-ready"

type Queue struct {
	client *redis.Client
}

func New(ctx context.Context, addr string) (*Queue, error) {
	client := redis.NewClient(&redis.Options{Addr: addr})
	if err := client.Ping(ctx).Err(); err != nil {
		return nil, err
	}
	return &Queue{client: client}, nil
}

func (q *Queue) Close() error {
	return q.client.Close()
}

// Score ranks higher-priority tasks first, and older tasks first within the
// same priority — the highest-priority, oldest-enqueued task always sorts lowest.
func Score(priority int16, enqueuedAt time.Time) float64 {
	if priority < 0 {
		priority = 0
	}
	if priority > 100 {
		priority = 100
	}
	return float64(100-priority)*1e13 + float64(enqueuedAt.UnixMilli())
}

// EnqueueReady adds a task to the ready queue. Call it whenever a task
// transitions into READY, whether at job submission or after a dependency completes.
func (q *Queue) EnqueueReady(ctx context.Context, taskID string, priority int16) error {
	return q.client.ZAdd(ctx, readyKey, redis.Z{
		Score:  Score(priority, time.Now()),
		Member: taskID,
	}).Err()
}

// RemoveReady drops a task from the ready queue, e.g. once it has been assigned.
func (q *Queue) RemoveReady(ctx context.Context, taskID string) error {
	return q.client.ZRem(ctx, readyKey, taskID).Err()
}

// PopReady removes and returns the highest-priority, oldest-enqueued ready
// task ID, or ("", false) if the queue is empty.
func (q *Queue) PopReady(ctx context.Context) (string, bool, error) {
	res, err := q.client.ZPopMin(ctx, readyKey, 1).Result()
	if err != nil {
		return "", false, err
	}
	if len(res) == 0 {
		return "", false, nil
	}
	taskID, _ := res[0].Member.(string)
	return taskID, true, nil
}

// ReadyLen reports how many tasks are currently ready and unassigned.
func (q *Queue) ReadyLen(ctx context.Context) (int64, error) {
	return q.client.ZCard(ctx, readyKey).Result()
}

// BlockingPopReady waits up to timeout for a ready task, returning ("",
// false, nil) on timeout rather than busy-polling PopReady.
func (q *Queue) BlockingPopReady(ctx context.Context, timeout time.Duration) (string, bool, error) {
	res, err := q.client.BZPopMin(ctx, timeout, readyKey).Result()
	if err == redis.Nil {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	taskID, _ := res.Member.(string)
	return taskID, true, nil
}

// EnqueueBuildReady adds a task to the build-ready queue. Call it whenever a
// task transitions into AWAITING_BUILD, whether at job submission or after
// a build-lease recovery.
func (q *Queue) EnqueueBuildReady(ctx context.Context, taskID string, priority int16) error {
	return q.client.ZAdd(ctx, buildReadyKey, redis.Z{
		Score:  Score(priority, time.Now()),
		Member: taskID,
	}).Err()
}

// BlockingPopBuildReady is the build-queue counterpart of BlockingPopReady.
func (q *Queue) BlockingPopBuildReady(ctx context.Context, timeout time.Duration) (string, bool, error) {
	res, err := q.client.BZPopMin(ctx, timeout, buildReadyKey).Result()
	if err == redis.Nil {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	taskID, _ := res.Member.(string)
	return taskID, true, nil
}
