package postgres

import "context"

// RegisterWorker inserts a new worker row and returns its id. Each process
// lifetime gets a fresh row; there is no re-registration under the same id.
func (s *Store) RegisterWorker(ctx context.Context, hostname string, cpuMillis, memoryMB, gpuUnits int32) (string, error) {
	var id string
	err := s.Pool.QueryRow(ctx, `
		INSERT INTO workers (hostname, cpu_millis_total, memory_mb_total, gpu_units_total, status, last_heartbeat)
		VALUES ($1, $2, $3, $4, 'ACTIVE', now())
		RETURNING id
	`, hostname, cpuMillis, memoryMB, gpuUnits).Scan(&id)
	return id, err
}

// TouchHeartbeat refreshes a worker's last-seen timestamp.
func (s *Store) TouchHeartbeat(ctx context.Context, workerID string) error {
	_, err := s.Pool.Exec(ctx, `UPDATE workers SET last_heartbeat = now() WHERE id = $1`, workerID)
	return err
}

// GetWorkerCapacity returns a worker's declared total capacity, as recorded
// at RegisterWorker time. Used when a worker opens its AssignTask stream, to
// seed the in-memory available-capacity tracking used for placement.
func (s *Store) GetWorkerCapacity(ctx context.Context, workerID string) (cpu, mem, gpu int32, err error) {
	err = s.Pool.QueryRow(ctx, `
		SELECT cpu_millis_total, memory_mb_total, gpu_units_total FROM workers WHERE id = $1
	`, workerID).Scan(&cpu, &mem, &gpu)
	return
}
