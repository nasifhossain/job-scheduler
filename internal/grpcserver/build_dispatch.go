package grpcserver

import (
	"context"
	"fmt"
	"log"

	"github.com/nasifhossain/job-scheduler/internal/schedulerpb"
	"github.com/nasifhossain/job-scheduler/internal/store/redisstore"
)

// pickBuilder returns a connected builder with a free build slot, preferring
// the least-loaded one — unlike pickWorker's best-fit (which packs tightly
// to reduce fragmentation across a multi-dimensional resource), a build slot
// is a single fungible unit, so spreading load evenly is the simpler and
// equally correct choice here.
func (s *Server) pickBuilder() *builderConn {
	s.mu.Lock()
	defer s.mu.Unlock()

	var best *builderConn
	for _, b := range s.builders {
		if b.inFlight >= b.maxConcurrent {
			continue
		}
		if best == nil || b.inFlight < best.inFlight {
			best = b
		}
	}
	if best != nil {
		best.inFlight++
	}
	return best
}

// BuildDispatch loads an AWAITING_BUILD task and hands it to a builder with
// a free slot. If none qualifies right now, the task is pushed back onto
// the build-ready queue so the next poll retries it — the same fallback
// Dispatch uses for the execution path.
func (s *Server) BuildDispatch(ctx context.Context, taskID string) error {
	task, err := s.store.GetTaskByID(ctx, taskID)
	if err != nil {
		return fmt.Errorf("load task %s: %w", taskID, err)
	}

	b := s.pickBuilder()
	if b == nil {
		if err := s.queue.EnqueueBuildReady(ctx, taskID, task.Priority); err != nil {
			return fmt.Errorf("requeue build task %s: %w", taskID, err)
		}
		return nil
	}
	builderID := b.id

	if err := s.store.StartBuild(ctx, task.ID); err != nil {
		s.releaseBuildSlot(builderID)
		return fmt.Errorf("start build for task %s: %w", taskID, err)
	}

	acquired, err := s.queue.AcquireLease(ctx, task.ID, builderID, redisstore.LeaseTTL)
	if err != nil {
		log.Printf("acquire build lease for task %s: %v", task.ID, err)
	} else if !acquired {
		log.Printf("WARNING: task %s already had an active lease at build-dispatch time", task.ID)
	}

	var fileURI, language string
	if task.FileURI != nil {
		fileURI = *task.FileURI
	}
	if task.Language != nil {
		language = *task.Language
	}
	assignment := &schedulerpb.BuildAssignment{
		TaskId:    task.ID,
		JobId:     task.JobID,
		TaskKey:   task.TaskKey,
		FileUri:   fileURI,
		Language:  language,
		AttemptNo: task.AttemptCount,
	}

	select {
	case b.ch <- assignment:
		log.Printf("dispatched build for task %s to builder %s", task.ID, builderID)
	default:
		log.Printf("builder %s not draining, build task %s left BUILDING for later recovery", builderID, task.ID)
	}
	return nil
}
