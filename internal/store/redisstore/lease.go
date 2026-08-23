package redisstore

import (
	"context"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

func leaseKey(taskID string) string {
	return "lease:" + taskID
}

// LeaseTTL is how long a lease survives without renewal. Set to roughly 3x
// the worker's heartbeat/renewal interval so ordinary network jitter doesn't
// trip a false LOST.
const LeaseTTL = 15 * time.Second

// AcquireLease grants task ownership to workerID if (and only if) no lease
// currently exists for the task — the NX guard is what prevents two
// schedulers, or a retrying dispatch, from both believing they own the same
// task at once.
func (q *Queue) AcquireLease(ctx context.Context, taskID, workerID string, ttl time.Duration) (bool, error) {
	return q.client.SetNX(ctx, leaseKey(taskID), workerID, ttl).Result()
}

// renewLeaseScript extends the TTL only if the caller still holds the lease;
// it must be atomic (get-then-expire is a race across two round trips).
var renewLeaseScript = redis.NewScript(`
	if redis.call("GET", KEYS[1]) == ARGV[1] then
		return redis.call("PEXPIRE", KEYS[1], ARGV[2])
	end
	return 0
`)

// RenewLease extends a lease's TTL if workerID is still its owner. Returns
// false (not granted) if the lease expired or was claimed by someone else.
func (q *Queue) RenewLease(ctx context.Context, taskID, workerID string, ttl time.Duration) (bool, error) {
	res, err := renewLeaseScript.Run(ctx, q.client, []string{leaseKey(taskID)}, workerID, ttl.Milliseconds()).Result()
	if err != nil {
		return false, err
	}
	n, ok := res.(int64)
	if !ok {
		return false, fmt.Errorf("unexpected renew result type %T", res)
	}
	return n == 1, nil
}

// releaseLeaseScript deletes a lease only if the caller still owns it.
var releaseLeaseScript = redis.NewScript(`
	if redis.call("GET", KEYS[1]) == ARGV[1] then
		return redis.call("DEL", KEYS[1])
	end
	return 0
`)

// ReleaseLease drops a lease once its task reaches a terminal report
// (completed/failed), so a stale key doesn't linger until TTL expiry.
func (q *Queue) ReleaseLease(ctx context.Context, taskID, workerID string) error {
	_, err := releaseLeaseScript.Run(ctx, q.client, []string{leaseKey(taskID)}, workerID).Result()
	return err
}

// LeaseAlive reports whether a task's lease key still exists — used by the
// sweeper to tell a healthy in-flight task from one whose owner went dark.
func (q *Queue) LeaseAlive(ctx context.Context, taskID string) (bool, error) {
	n, err := q.client.Exists(ctx, leaseKey(taskID)).Result()
	if err != nil {
		return false, err
	}
	return n == 1, nil
}
