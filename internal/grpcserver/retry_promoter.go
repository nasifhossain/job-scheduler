package grpcserver

import (
	"context"
	"log"
)

// PromoteDueRetries flips every RETRYING task whose backoff has elapsed
// back to READY and pushes it onto the ready queue for re-dispatch.
func (s *Server) PromoteDueRetries(ctx context.Context) {
	tasks, err := s.store.PromoteDueRetries(ctx)
	if err != nil {
		log.Printf("retry promoter: %v", err)
		return
	}
	for _, t := range tasks {
		if err := s.queue.EnqueueReady(ctx, t.ID, t.Priority); err != nil {
			log.Printf("retry promoter: enqueue task %s: %v", t.ID, err)
			continue
		}
		log.Printf("task %s promoted from RETRYING to READY, re-enqueued", t.ID)
	}
}
