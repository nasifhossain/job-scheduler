package grpcserver

import (
	"context"
	"log"
)

// SweepExpiredBuildLeases finds BUILDING tasks whose Redis lease has
// expired — meaning the builder that claimed them stopped renewing — and
// recovers them by flipping back to AWAITING_BUILD and re-enqueuing
// immediately. Unlike the execution sweeper, there's no backoff/retry-budget
// stage to wait through: a lease dying mid-build is treated as transient
// infra flakiness, safe to retry right away.
func (s *Server) SweepExpiredBuildLeases(ctx context.Context) {
	taskIDs, err := s.store.ListBuildingTasks(ctx)
	if err != nil {
		log.Printf("build sweeper: list building tasks: %v", err)
		return
	}

	for _, taskID := range taskIDs {
		alive, err := s.queue.LeaseAlive(ctx, taskID)
		if err != nil {
			log.Printf("build sweeper: check lease for task %s: %v", taskID, err)
			continue
		}
		if alive {
			continue
		}

		if err := s.store.MarkBuildLost(ctx, taskID); err != nil {
			log.Printf("build sweeper: mark build %s lost: %v", taskID, err)
			continue
		}

		task, err := s.store.GetTaskByID(ctx, taskID)
		if err != nil {
			log.Printf("build sweeper: load task %s: %v", taskID, err)
			continue
		}
		if err := s.queue.EnqueueBuildReady(ctx, taskID, task.Priority); err != nil {
			log.Printf("build sweeper: re-enqueue task %s: %v", taskID, err)
			continue
		}
		log.Printf("build sweeper: task %s LOST (lease expired), re-enqueued for build", taskID)
	}
}
