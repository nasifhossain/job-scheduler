package grpcserver

import (
	"context"
	"fmt"
	"log"

	"github.com/nasifhossain/job-scheduler/internal/schedulerpb"
	"github.com/nasifhossain/job-scheduler/internal/store/redisstore"
)

// pickWorker returns a connected worker with enough available capacity for
// the given requirement, preferring the least-leftover-capacity fit
// (best-fit) to reduce fragmentation — packing tightly rather than spreading
// evenly, which would starve larger tasks. Selection and the capacity
// decrement happen atomically under the same lock, since two concurrent
// Dispatch calls choosing the same worker's headroom is exactly the race
// this exists to prevent.
func (s *Server) pickWorker(cpu, mem, gpu int32) *workerConn {
	s.mu.Lock()
	defer s.mu.Unlock()

	var best *workerConn
	var bestSlack int64
	for _, w := range s.workers {
		if w.cpuAvail < cpu || w.memAvail < mem || w.gpuAvail < gpu {
			continue
		}
		slack := int64(w.cpuAvail-cpu) + int64(w.memAvail-mem) + int64(w.gpuAvail-gpu)
		if best == nil || slack < bestSlack {
			best = w
			bestSlack = slack
		}
	}
	if best != nil {
		best.cpuAvail -= cpu
		best.memAvail -= mem
		best.gpuAvail -= gpu
	}
	return best
}

// releaseCapacity restores a worker's capacity once a task it was running
// leaves RUNNING (completed, failed, or recovered as lost), clamped to the
// worker's total so a bookkeeping error can't drift capacity upward forever.
func (s *Server) releaseCapacity(workerID string, cpu, mem, gpu int32) {
	s.mu.Lock()
	defer s.mu.Unlock()
	w, ok := s.workers[workerID]
	if !ok {
		return // worker disconnected; nothing to restore capacity on
	}
	w.cpuAvail = min(w.cpuAvail+cpu, w.cpuTotal)
	w.memAvail = min(w.memAvail+mem, w.memTotal)
	w.gpuAvail = min(w.gpuAvail+gpu, w.gpuTotal)
}

// Dispatch loads a ready task and hands it to a worker with enough available
// capacity. If none qualifies right now — nobody connected, or everyone's
// full — the task is pushed back onto the ready queue so the next poll
// retries it.
func (s *Server) Dispatch(ctx context.Context, taskID string) error {
	task, err := s.store.GetTaskByID(ctx, taskID)
	if err != nil {
		return fmt.Errorf("load task %s: %w", taskID, err)
	}

	w := s.pickWorker(task.CPUMillis, task.MemoryMB, task.GPUUnits)
	if w == nil {
		if err := s.queue.EnqueueReady(ctx, taskID, task.Priority); err != nil {
			return fmt.Errorf("requeue task %s: %w", taskID, err)
		}
		return nil
	}
	workerID := w.id

	attemptNo, err := s.store.StartAttempt(ctx, task.ID, workerID)
	if err != nil {
		s.releaseCapacity(workerID, task.CPUMillis, task.MemoryMB, task.GPUUnits)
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

	var image, binaryURI, binarySHA256 string
	if task.Image != nil {
		image = *task.Image
	}
	if task.BinaryURI != nil {
		binaryURI = *task.BinaryURI
	}
	if task.BinarySHA256 != nil {
		binarySHA256 = *task.BinarySHA256
	}
	assignment := &schedulerpb.TaskAssignment{
		TaskId:       task.ID,
		JobId:        task.JobID,
		TaskKey:      task.TaskKey,
		Command:      task.Command,
		AttemptNo:    attemptNo,
		TimeoutSec:   task.TimeoutSec,
		Image:        image,
		BinaryUri:    binaryURI,
		BinarySha256: binarySHA256,
		Resources: &schedulerpb.Capacity{
			CpuMillis: task.CPUMillis,
			MemoryMb:  task.MemoryMB,
			GpuUnits:  task.GPUUnits,
		},
	}

	// The attempt is already recorded RUNNING, and capacity already claimed,
	// at this point. If the worker disconnected in the gap between
	// pickWorker and this send, the channel has no reader and the assignment
	// is dropped rather than blocking forever; the task is left RUNNING with
	// no worker acting on it. The lease/heartbeat sweeper is what detects
	// and recovers that case (LOST -> retry), releasing this capacity then.
	select {
	case w.ch <- assignment:
		log.Printf("dispatched task %s (attempt %d) to worker %s", task.ID, attemptNo, workerID)
	default:
		log.Printf("worker %s not draining, task %s left RUNNING for later recovery", workerID, task.ID)
	}
	return nil
}
