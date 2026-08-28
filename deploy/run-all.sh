#!/usr/bin/env bash
# Brings up the whole stack on a single machine for local dev/testing:
# infra (postgres/redis/minio) + apiserver, then scheduler, then a worker
# and a generator — each of the latter three is its own compose project
# (deploy/*-compose.yml), driven by its own deploy/*.env file, same as the
# manual "cp *.env.example *.env, edit it, --env-file" workflow those files
# document — this script just runs that workflow for all of them in order.
#
# Usage:
#   deploy/run-all.sh          # start everything
#   deploy/run-all.sh down     # tear everything down
set -euo pipefail

cd "$(dirname "$0")/.."

if [[ "${1:-}" == "down" ]]; then
	docker compose -f deploy/generator-compose.yml --env-file deploy/generator.env down
	docker compose -f deploy/worker-compose.yml --env-file deploy/worker.env down
	docker compose -f deploy/scheduler-compose.yml --env-file deploy/scheduler.env down
	docker compose -f deploy/docker-compose.yml down
	exit 0
fi

for f in deploy/scheduler.env deploy/worker.env deploy/generator.env; do
	if [[ ! -f "$f" ]]; then
		echo "missing $f — cp ${f}.example $f and fill in real addresses first" >&2
		exit 1
	fi
done

echo "==> starting infra (postgres, redis, minio) + apiserver"
docker compose -f deploy/docker-compose.yml up -d --build

echo "==> waiting for postgres to be healthy"
until [[ "$(docker inspect -f '{{.State.Health.Status}}' job-scheduler-postgres 2>/dev/null)" == "healthy" ]]; do
	sleep 2
done

echo "==> running migrations"
if command -v migrate >/dev/null 2>&1; then
	migrate -path migrations -database "postgres://scheduler:scheduler@localhost:5432/job_scheduler?sslmode=disable" up
else
	echo "migrate CLI not found (brew install golang-migrate), skipping — apply migrations manually" >&2
fi

echo "==> starting scheduler"
docker compose -f deploy/scheduler-compose.yml --env-file deploy/scheduler.env up -d --build

echo "==> waiting for scheduler to accept connections"
until nc -z localhost "$(grep -oE '^SCHEDULER_PORT=[0-9]+' deploy/scheduler.env | cut -d= -f2 || echo 50051)" 2>/dev/null; do
	sleep 1
done

echo "==> starting worker"
docker compose -f deploy/worker-compose.yml --env-file deploy/worker.env up -d --build

echo "==> starting generator"
docker compose -f deploy/generator-compose.yml --env-file deploy/generator.env up -d --build

cat <<EOF

==> all services up:
    apiserver:      http://localhost:3000
    minio console:  http://localhost:9001  (minioadmin/minioadmin)
    pgadmin:        http://localhost:5050  (admin@example.com/admin)
    scheduler grpc: localhost:50051

Tear down with: deploy/run-all.sh down
EOF
