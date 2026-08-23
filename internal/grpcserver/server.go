// Package grpcserver implements the scheduler-worker data plane: worker
// registration, heartbeats, task assignment, and result reporting.
package grpcserver

import (
	"context"
	"log"
	"sync"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nasifhossain/job-scheduler/internal/schedulerpb"
	"github.com/nasifhossain/job-scheduler/internal/store/postgres"
	"github.com/nasifhossain/job-scheduler/internal/store/redisstore"
)

// workerConn is a connected worker: its declared total capacity, how much of
// that capacity is currently unclaimed, and the channel its AssignTask
// stream reads from.
type workerConn struct {
	id       string
	cpuTotal int32
	memTotal int32
	gpuTotal int32
	cpuAvail int32
	memAvail int32
	gpuAvail int32
	ch       chan *schedulerpb.TaskAssignment
}

type Server struct {
	schedulerpb.UnimplementedSchedulerWorkerServer

	store *postgres.Store
	queue *redisstore.Queue

	mu      sync.Mutex
	workers map[string]*workerConn
}

func New(store *postgres.Store, queue *redisstore.Queue) *Server {
	return &Server{
		store:   store,
		queue:   queue,
		workers: make(map[string]*workerConn),
	}
}

func (s *Server) RegisterWorker(ctx context.Context, req *schedulerpb.RegisterWorkerRequest) (*schedulerpb.RegisterWorkerResponse, error) {
	capacity := req.GetCapacity()
	workerID, err := s.store.RegisterWorker(ctx, req.GetHostname(), capacity.GetCpuMillis(), capacity.GetMemoryMb(), capacity.GetGpuUnits())
	if err != nil {
		return nil, err
	}
	log.Printf("worker registered: id=%s hostname=%s cpu=%d mem=%d gpu=%d", workerID, req.GetHostname(), capacity.GetCpuMillis(), capacity.GetMemoryMb(), capacity.GetGpuUnits())
	return &schedulerpb.RegisterWorkerResponse{WorkerId: workerID}, nil
}

func (s *Server) Heartbeat(ctx context.Context, req *schedulerpb.HeartbeatRequest) (*schedulerpb.HeartbeatResponse, error) {
	if err := s.store.TouchHeartbeat(ctx, req.GetWorkerId()); err != nil {
		return nil, err
	}
	return &schedulerpb.HeartbeatResponse{}, nil
}

// AssignTask is the long-lived server-streaming call a worker opens once
// after registering. Its declared capacity is loaded from Postgres (the
// durable record written at RegisterWorker time) to seed this connection's
// available-capacity tracking, which placement in dispatch.go reads and
// updates. The scheduler pushes assignments into the worker's channel from
// Dispatch as tasks are placed on it.
func (s *Server) AssignTask(req *schedulerpb.AssignTaskRequest, stream schedulerpb.SchedulerWorker_AssignTaskServer) error {
	workerID := req.GetWorkerId()

	cpu, mem, gpu, err := s.store.GetWorkerCapacity(stream.Context(), workerID)
	if err != nil {
		return status.Errorf(codes.NotFound, "unknown worker %s: %v", workerID, err)
	}

	wc := &workerConn{
		id:       workerID,
		cpuTotal: cpu, memTotal: mem, gpuTotal: gpu,
		cpuAvail: cpu, memAvail: mem, gpuAvail: gpu,
		ch: make(chan *schedulerpb.TaskAssignment, 16),
	}

	s.mu.Lock()
	s.workers[workerID] = wc
	s.mu.Unlock()

	log.Printf("worker stream opened: id=%s capacity cpu=%d mem=%d gpu=%d", workerID, cpu, mem, gpu)

	defer func() {
		s.mu.Lock()
		delete(s.workers, workerID)
		s.mu.Unlock()
		log.Printf("worker stream closed: id=%s", workerID)
	}()

	for {
		select {
		case <-stream.Context().Done():
			return nil
		case assignment := <-wc.ch:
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
	task, err := s.store.GetTaskByID(ctx, req.GetTaskId())
	if err != nil {
		return nil, err
	}

	children, err := s.store.CompleteTaskSuccess(ctx, req.GetTaskId(), req.GetExitCode(), req.GetLogUri())
	if err != nil {
		return nil, err
	}
	s.releaseCapacity(req.GetWorkerId(), task.CPUMillis, task.MemoryMB, task.GPUUnits)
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
	task, err := s.store.GetTaskByID(ctx, req.GetTaskId())
	if err != nil {
		return nil, err
	}

	cancelled, permanent, err := s.store.FailTask(ctx, req.GetTaskId(), req.GetExitCode(), req.GetFailureReason())
	if err != nil {
		return nil, err
	}
	s.releaseCapacity(req.GetWorkerId(), task.CPUMillis, task.MemoryMB, task.GPUUnits)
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
