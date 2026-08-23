// Package grpcserver implements the scheduler-worker data plane: worker
// registration, heartbeats, task assignment, and result reporting.
package grpcserver

import (
	"context"
	"log"
	"sync"

	"github.com/nasifhossain/job-scheduler/internal/schedulerpb"
	"github.com/nasifhossain/job-scheduler/internal/store/postgres"
	"github.com/nasifhossain/job-scheduler/internal/store/redisstore"
)

type Server struct {
	schedulerpb.UnimplementedSchedulerWorkerServer

	store *postgres.Store
	queue *redisstore.Queue

	mu      sync.Mutex
	workers map[string]chan *schedulerpb.TaskAssignment
	order   []string
	next    int
}

func New(store *postgres.Store, queue *redisstore.Queue) *Server {
	return &Server{
		store:   store,
		queue:   queue,
		workers: make(map[string]chan *schedulerpb.TaskAssignment),
	}
}

func (s *Server) RegisterWorker(ctx context.Context, req *schedulerpb.RegisterWorkerRequest) (*schedulerpb.RegisterWorkerResponse, error) {
	capacity := req.GetCapacity()
	workerID, err := s.store.RegisterWorker(ctx, req.GetHostname(), capacity.GetCpuMillis(), capacity.GetMemoryMb(), capacity.GetGpuUnits())
	if err != nil {
		return nil, err
	}
	log.Printf("worker registered: id=%s hostname=%s", workerID, req.GetHostname())
	return &schedulerpb.RegisterWorkerResponse{WorkerId: workerID}, nil
}

func (s *Server) Heartbeat(ctx context.Context, req *schedulerpb.HeartbeatRequest) (*schedulerpb.HeartbeatResponse, error) {
	if err := s.store.TouchHeartbeat(ctx, req.GetWorkerId()); err != nil {
		return nil, err
	}
	return &schedulerpb.HeartbeatResponse{}, nil
}

// AssignTask is the long-lived server-streaming call a worker opens once
// after registering. The scheduler pushes assignments into the worker's
// channel from Dispatch as tasks are placed on it.
func (s *Server) AssignTask(req *schedulerpb.AssignTaskRequest, stream schedulerpb.SchedulerWorker_AssignTaskServer) error {
	workerID := req.GetWorkerId()
	ch := make(chan *schedulerpb.TaskAssignment, 16)

	s.mu.Lock()
	s.workers[workerID] = ch
	s.order = append(s.order, workerID)
	s.mu.Unlock()

	log.Printf("worker stream opened: id=%s", workerID)

	defer func() {
		s.mu.Lock()
		delete(s.workers, workerID)
		for i, id := range s.order {
			if id == workerID {
				s.order = append(s.order[:i], s.order[i+1:]...)
				break
			}
		}
		s.mu.Unlock()
		log.Printf("worker stream closed: id=%s", workerID)
	}()

	for {
		select {
		case <-stream.Context().Done():
			return nil
		case assignment := <-ch:
			if err := stream.Send(assignment); err != nil {
				return err
			}
		}
	}
}

func (s *Server) ReportStarted(ctx context.Context, req *schedulerpb.ReportStartedRequest) (*schedulerpb.Empty, error) {
	if err := s.store.MarkAttemptStarted(ctx, req.GetTaskId()); err != nil {
		return nil, err
	}
	return &schedulerpb.Empty{}, nil
}

func (s *Server) ReportCompleted(ctx context.Context, req *schedulerpb.ReportCompletedRequest) (*schedulerpb.Empty, error) {
	children, err := s.store.CompleteTaskSuccess(ctx, req.GetTaskId(), req.GetExitCode(), req.GetLogUri())
	if err != nil {
		return nil, err
	}
	if err := s.queue.ReleaseLease(ctx, req.GetTaskId(), req.GetWorkerId()); err != nil {
		log.Printf("release lease for task %s: %v", req.GetTaskId(), err)
	}
	for _, child := range children {
		if err := s.queue.EnqueueReady(ctx, child.ID, child.Priority); err != nil {
			log.Printf("enqueue child task %s: %v", child.ID, err)
		}
	}
	log.Printf("task completed: id=%s exit_code=%d", req.GetTaskId(), req.GetExitCode())
	return &schedulerpb.Empty{}, nil
}

func (s *Server) ReportFailed(ctx context.Context, req *schedulerpb.ReportFailedRequest) (*schedulerpb.Empty, error) {
	cancelled, permanent, err := s.store.FailTask(ctx, req.GetTaskId(), req.GetExitCode(), req.GetFailureReason())
	if err != nil {
		return nil, err
	}
	if err := s.queue.ReleaseLease(ctx, req.GetTaskId(), req.GetWorkerId()); err != nil {
		log.Printf("release lease for task %s: %v", req.GetTaskId(), err)
	}
	if permanent {
		log.Printf("task failed: id=%s reason=%q retries exhausted, cascaded_cancel=%d", req.GetTaskId(), req.GetFailureReason(), len(cancelled))
	} else {
		log.Printf("task failed: id=%s reason=%q scheduled for retry with backoff", req.GetTaskId(), req.GetFailureReason())
	}
	return &schedulerpb.Empty{}, nil
}

// RenewLease keeps a worker's ownership of a RUNNING task alive. It only
// extends the TTL if the caller still holds the lease — a worker that lost
// and regained connectivity after another owner took over gets Granted:
// false and should stop working on the task.
func (s *Server) RenewLease(ctx context.Context, req *schedulerpb.RenewLeaseRequest) (*schedulerpb.RenewLeaseResponse, error) {
	granted, err := s.queue.RenewLease(ctx, req.GetTaskId(), req.GetWorkerId(), redisstore.LeaseTTL)
	if err != nil {
		return nil, err
	}
	return &schedulerpb.RenewLeaseResponse{Granted: granted}, nil
}
