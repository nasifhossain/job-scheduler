// Package grpcserver implements the scheduler-worker data plane: worker
// registration, heartbeats, task assignment, and result reporting.
package grpcserver

import (
	"context"
	"log"
	"sync"

	"github.com/google/uuid"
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

// builderConn is a connected builder: its declared concurrency, how many
// build slots are currently claimed, and the channel its ClaimBuild stream
// reads from. Unlike workerConn, this has no durable Postgres-backed
// capacity — a builder's concurrency is just an in-memory slot count that
// naturally resets if it reconnects, since build placement doesn't need to
// survive a scheduler restart the way execution placement does.
type builderConn struct {
	id            string
	maxConcurrent int32
	inFlight      int32
	ch            chan *schedulerpb.BuildAssignment
}

type Server struct {
	schedulerpb.UnimplementedSchedulerWorkerServer

	store *postgres.Store
	queue *redisstore.Queue

	mu       sync.Mutex
	workers  map[string]*workerConn
	builders map[string]*builderConn
}

func New(store *postgres.Store, queue *redisstore.Queue) *Server {
	return &Server{
		store:    store,
		queue:    queue,
		workers:  make(map[string]*workerConn),
		builders: make(map[string]*builderConn),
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
// false and should stop working on the task. Builders reuse this same RPC
// for BUILDING tasks (see RegisterBuilder's doc comment).
func (s *Server) RenewLease(ctx context.Context, req *schedulerpb.RenewLeaseRequest) (*schedulerpb.RenewLeaseResponse, error) {
	granted, err := s.queue.RenewLease(ctx, req.GetTaskId(), req.GetWorkerId(), redisstore.LeaseTTL)
	if err != nil {
		return nil, err
	}
	return &schedulerpb.RenewLeaseResponse{Granted: granted}, nil
}

// RegisterBuilder registers a generator-service instance's build
// concurrency. Unlike RegisterWorker, nothing is persisted to Postgres —
// build placement is pure in-memory bookkeeping, reset on reconnect.
func (s *Server) RegisterBuilder(ctx context.Context, req *schedulerpb.RegisterBuilderRequest) (*schedulerpb.RegisterBuilderResponse, error) {
	builderID := uuid.NewString()
	log.Printf("builder registered: id=%s hostname=%s", builderID, req.GetHostname())
	return &schedulerpb.RegisterBuilderResponse{BuilderId: builderID}, nil
}

// ClaimBuild is the builder-side counterpart of AssignTask: a long-lived,
// server-streaming call a builder opens once after registering, into which
// BuildDispatch pushes BuildAssignments as they're placed.
func (s *Server) ClaimBuild(req *schedulerpb.ClaimBuildRequest, stream schedulerpb.SchedulerWorker_ClaimBuildServer) error {
	builderID := req.GetBuilderId()

	bc := &builderConn{
		id:            builderID,
		maxConcurrent: req.GetMaxConcurrentBuilds(),
		ch:            make(chan *schedulerpb.BuildAssignment, 16),
	}

	s.mu.Lock()
	s.builders[builderID] = bc
	s.mu.Unlock()

	log.Printf("builder stream opened: id=%s", builderID)

	defer func() {
		s.mu.Lock()
		delete(s.builders, builderID)
		s.mu.Unlock()
		log.Printf("builder stream closed: id=%s", builderID)
	}()

	for {
		select {
		case <-stream.Context().Done():
			return nil
		case assignment := <-bc.ch:
			if err := stream.Send(assignment); err != nil {
				return err
			}
		}
	}
}

// ReportBuildCompleted records a successfully compiled artifact and, if the
// task is now READY (its dependencies were already satisfied), pushes it
// onto the execution-ready queue — the same worker dispatch path used by
// any other READY task, unaware its binary_uri came from a build rather
// than a direct upload.
func (s *Server) ReportBuildCompleted(ctx context.Context, req *schedulerpb.ReportBuildCompletedRequest) (*schedulerpb.Empty, error) {
	ready, err := s.store.CompleteBuild(ctx, req.GetTaskId(), req.GetBinaryUri(), req.GetBinarySha256(), req.GetBuildLogUri(), req.GetImage())
	if err != nil {
		return nil, err
	}
	s.releaseBuildSlot(req.GetBuilderId())
	if err := s.queue.ReleaseLease(ctx, req.GetTaskId(), req.GetBuilderId()); err != nil {
		log.Printf("release lease for task %s: %v", req.GetTaskId(), err)
	}
	if ready {
		task, err := s.store.GetTaskByID(ctx, req.GetTaskId())
		if err != nil {
			log.Printf("load task %s after build: %v", req.GetTaskId(), err)
		} else if err := s.queue.EnqueueReady(ctx, task.ID, task.Priority); err != nil {
			log.Printf("enqueue built task %s: %v", task.ID, err)
		}
	}
	log.Printf("build completed: task=%s binary_uri=%s", req.GetTaskId(), req.GetBinaryUri())
	return &schedulerpb.Empty{}, nil
}

// ReportBuildFailed marks a task permanently FAILED — compile errors don't
// get retried the way transient execution failures do; the source needs
// fixing and re-uploading.
func (s *Server) ReportBuildFailed(ctx context.Context, req *schedulerpb.ReportBuildFailedRequest) (*schedulerpb.Empty, error) {
	cancelled, err := s.store.FailBuild(ctx, req.GetTaskId(), req.GetFailureReason(), req.GetBuildLogUri())
	if err != nil {
		return nil, err
	}
	s.releaseBuildSlot(req.GetBuilderId())
	if err := s.queue.ReleaseLease(ctx, req.GetTaskId(), req.GetBuilderId()); err != nil {
		log.Printf("release lease for task %s: %v", req.GetTaskId(), err)
	}
	log.Printf("build failed: task=%s reason=%q cascaded_cancel=%d", req.GetTaskId(), req.GetFailureReason(), len(cancelled))
	return &schedulerpb.Empty{}, nil
}

func (s *Server) releaseBuildSlot(builderID string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if b, ok := s.builders[builderID]; ok && b.inFlight > 0 {
		b.inFlight--
	}
}
