package grpcserver

import (
	"context"
	"fmt"
	"log"

	"github.com/nasifhossain/job-scheduler/internal/schedulerpb"
	"github.com/nasifhossain/job-scheduler/internal/store/redisstore"
)

// pickWorker returns the next worker channel in round-robin order, or false
// if no worker is currently connected. Placement is first-fit-by-rotation —
// resource-aware scoring is Milestone 5.
func (s *Server) pickWorker() (string, chan *schedulerpb.TaskAssignment, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if len(s.order) == 0 {
		return "", nil, false
	}
	s.next = s.next % len(s.order)
	workerID := s.order[s.next]
	s.next++
	return workerID, s.workers[workerID], true
}

// Dispatch loads a ready task and hands it to the next available worker. If
// no worker is connected, the task is pushed back onto the ready queue so
// the next poll retries it.
func (s *Server) Dispatch(ctx context.Context, taskID string) error {
	task, err := s.store.GetTaskByID(ctx, taskID)
	if err != nil {
		return fmt.Errorf("load task %s: %w", taskID, err)
	}

	workerID, ch, ok := s.pickWorker()
	if !ok {
		if err := s.queue.EnqueueReady(ctx, taskID, task.Priority); err != nil {
			return fmt.Errorf("requeue task %s: %w", taskID, err)
		}
		return nil
	}

	attemptNo, err := s.store.StartAttempt(ctx, task.ID, workerID)
	if err != nil {
		return fmt.Errorf("start attempt for task %s: %w", taskID, err)
	}

	acquired, err := s.queue.AcquireLease(ctx, task.ID, workerID, redisstore.LeaseTTL)
	if err != nil {
		log.Printf("acquire lease for task %s: %v", task.ID, err)
	} else if !acquired {
		// Should not happen in single-scheduler operation: StartAttempt only
		// succeeds for a task that was READY, so no lease should already
		// exist. Logged loudly since it signals either a bug or a second
		// scheduler instance running concurrently without coordination.
		log.Printf("WARNING: task %s already had an active lease at dispatch time", task.ID)
	}

	assignment := &schedulerpb.TaskAssignment{
		TaskId:     task.ID,
		JobId:      task.JobID,
		TaskKey:    task.TaskKey,
		Command:    task.Command,
		AttemptNo:  attemptNo,
		TimeoutSec: task.TimeoutSec,
	}

	// The attempt is already recorded RUNNING at this point. If the worker
	// disconnected in the gap between pickWorker and this send, the channel
	// has no reader and the assignment is dropped rather than blocking
	// forever; the task is left RUNNING with no worker acting on it. Milestone
	// 4's lease/heartbeat sweeper is what's meant to detect and recover that
	// case (LOST -> retry) — there is no compensating requeue here yet.
	select {
	case ch <- assignment:
		log.Printf("dispatched task %s (attempt %d) to worker %s", task.ID, attemptNo, workerID)
	default:
		log.Printf("worker %s not draining, task %s left RUNNING for later recovery", workerID, task.ID)
	}
	return nil
}
