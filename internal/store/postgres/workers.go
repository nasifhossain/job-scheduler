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
