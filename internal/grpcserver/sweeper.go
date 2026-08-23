package grpcserver

import (
	"context"
	"log"
)

// SweepExpiredLeases finds RUNNING tasks whose Redis lease has expired —
// meaning the worker that owned them stopped renewing, whether it crashed,
// was network-partitioned, or its process was killed — and recovers them:
// back to READY for re-dispatch if retry budget remains, else permanently
// FAILED with descendants cascade-cancelled.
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

		requeued, err := s.store.MarkTaskLost(ctx, t.ID)
		if err != nil {
			// Most commonly: the task already left RUNNING (worker's report
			// landed between ListRunningTasks and here) — MarkTaskLost's
			// WHERE status = 'RUNNING' guard just no-ops via ErrNoRows-style
			// scan failure. Nothing to recover in that case.
			log.Printf("sweeper: mark task %s lost: %v", t.ID, err)
			continue
		}

		if requeued {
			if err := s.queue.EnqueueReady(ctx, t.ID, t.Priority); err != nil {
				log.Printf("sweeper: requeue lost task %s: %v", t.ID, err)
			}
			log.Printf("sweeper: task %s LOST (lease expired), requeued for retry", t.ID)
		} else {
			log.Printf("sweeper: task %s LOST (lease expired), retries exhausted, permanently FAILED", t.ID)
		}
	}
}
