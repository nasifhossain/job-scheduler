// Package retry computes the delay before a failed task's next attempt.
package retry

import (
	"math/rand"
	"time"
)

const (
	base     = 2 * time.Second
	maxDelay = 5 * time.Minute
)

// Backoff returns the delay before retrying a task whose Nth attempt
// (1-indexed: the attempt that just failed) just ended. It grows
// exponentially — attempt 1 -> ~2s, attempt 2 -> ~4s, attempt 3 -> ~8s, capped
// at maxDelay — with full jitter in [0, base) added so many tasks failing
// together (e.g. one bad worker) don't all retry in lockstep.
func Backoff(attempt int32) time.Duration {
	if attempt < 1 {
		attempt = 1
	}

	exp := base
	// attempt-1 doublings; cap the shift to avoid overflow on pathological attempt counts.
	shift := attempt - 1
	if shift > 20 {
		shift = 20
	}
	for range int(shift) {
		exp *= 2
		if exp >= maxDelay {
			exp = maxDelay
			break
		}
	}

	jitter := time.Duration(rand.Int63n(int64(base)))
	delay := exp + jitter
	if delay > maxDelay {
		delay = maxDelay
	}
	return delay
}
