#!/usr/bin/env bash
# Reproduce the benchmark in the README.
#
# Needs Postgres and Redis running (e.g. `docker compose up -d postgres redis`).
# WARNING: wipes the database named in DATABASE_URL.
#
#   bench/run_benchmarks.sh            # 30s per scenario
#   DURATION=10 bench/run_benchmarks.sh
set -euo pipefail
cd "$(dirname "$0")/.."

DURATION=${DURATION:-30}
CONCURRENCY=${CONCURRENCY:-32}
WORKERS=${WORKERS:-4}      # ~2 per CPU core for sync gunicorn workers
PROCS=${PROCS:-2}          # load generator processes
VIEWERS=${VIEWERS:-500}

export DJANGO_DEBUG=0
export ACCESS_LOG_LEVEL=WARNING
export GIFT_RATE_LIMIT=1000000/second
export REDIS_URL=${BENCH_REDIS_URL:-redis://127.0.0.1:6379/2}
export DB_CONN_MAX_AGE=600

uv run python manage.py collectstatic --noinput -v0

run_scenario() {
  local label=$1 mode=$2 streams=$3
  echo "== $label (CREATOR_CREDIT_MODE=$mode, streams=$streams)"
  uv run python manage.py flush --noinput
  uv run python -c "import redis,os; redis.Redis.from_url(os.environ['REDIS_URL']).flushdb()"
  uv run python manage.py seed_bench --viewers "$VIEWERS" --streams "$streams"

  CREATOR_CREDIT_MODE=$mode uv run gunicorn config.wsgi -w "$WORKERS" -b 127.0.0.1:8000 \
    --log-level warning &
  local pid=$!
  sleep 4

  # Short warm-up so connection setup and caches don't count.
  uv run python bench/loadgen.py --duration 3 --concurrency "$CONCURRENCY" --procs "$PROCS" \
    --label warmup >/dev/null
  uv run python bench/loadgen.py --duration "$DURATION" --concurrency "$CONCURRENCY" --procs "$PROCS" \
    --label "$label"

  kill "$pid"; wait "$pid" 2>/dev/null || true

  if [[ $mode == async ]]; then
    # How fast does the worker clear the backlog the request path produced?
    CREATOR_CREDIT_MODE=$mode uv run python bench/drain_rate.py --label "$label-drain"
  fi
  CREATOR_CREDIT_MODE=$mode uv run python manage.py reconcile
}

# 1. Database-level: the send-gift transaction from N connections, one hot creator.
uv run python manage.py flush --noinput
uv run python manage.py seed_bench --viewers "$VIEWERS" --streams 1
for c in 8 32 64 128; do
  for mode in sync sharded async; do
    uv run python bench/hot_row.py --mode "$mode" --concurrency "$c" --duration "$DURATION"
  done
done

# 2. End to end over HTTP.
run_scenario sync-hot-creator sync 1
run_scenario async-hot-creator async 1
run_scenario sync-100-creators sync 100
run_scenario async-100-creators async 100

uv run python bench/summarise.py
