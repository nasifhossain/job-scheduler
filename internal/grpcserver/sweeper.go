package grpcserver

import (
	"context"
	"log"
)

// SweepExpiredLeases finds RUNNING tasks whose Redis lease has expired —
// meaning the worker that owned them stopped renewing, whether it crashed,
// was network-partitioned, or its process was killed — and recovers them:
// RETRYING with backoff if retry budget remains (the retry-promotion loop
// re-enqueues it once its delay elapses), else permanently FAILED with
// descendants cascade-cancelled.
//
// This is the mechanism that fulfills "detect worker failure and make
// eligible tasks runnable again" without waiting on the worker itself to
// ever report back.
func (s *Server) SweepExpiredLeases(ctx context.Context) {
	tasks, err := s.store.ListRunningTasks(ctx)
	if err != nil {
		log.Printf("sweeper: list running tasks: %v", err)
		return
	}

	for _, t := range tasks {
		alive, err := s.queue.LeaseAlive(ctx, t.ID)
		if err != nil {
			log.Printf("sweeper: check lease for task %s: %v", t.ID, err)
			continue
		}
		if alive {
			continue
		}

		retrying, err := s.store.MarkTaskLost(ctx, t.ID)
		if err != nil {
			// Most commonly: the task already left RUNNING (worker's report
			// landed between ListRunningTasks and here) — MarkTaskLost's
			// WHERE status = 'RUNNING' guard just no-ops via ErrNoRows-style
			// scan failure. Nothing to recover in that case.
			log.Printf("sweeper: mark task %s lost: %v", t.ID, err)
			continue
		}

		if retrying {
			log.Printf("sweeper: task %s LOST (lease expired), scheduled for retry with backoff", t.ID)
		} else {
			log.Printf("sweeper: task %s LOST (lease expired), retries exhausted, permanently FAILED", t.ID)
		}
	}
}
