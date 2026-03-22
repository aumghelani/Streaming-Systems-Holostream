#!/usr/bin/env bash
# run_batch_sweep.sh — sweeps batch sizes from 1024 to 65536 (doubling each step)
# and collects throughput/latency metrics for each size.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
LOG_DIR="$SCRIPT_DIR/logs"
CSV_FILE="$SCRIPT_DIR/batch_sweep_results.csv"

BENCHMARK_DURATION=${BENCHMARK_DURATION:-60}

BATCH_SIZES=(1024 2048 4096 8192 16384 32768 65536)

mkdir -p "$LOG_DIR"

# Write CSV header if file does not exist
if [ ! -f "$CSV_FILE" ]; then
    echo "batch_size,throughput_recs_per_sec,avg_batch_latency_ms,total_time_sec" > "$CSV_FILE"
fi

cleanup() {
    echo "  Cleaning up processes..."
    kill $COORD_PID 2>/dev/null || true
    for pid in "${WORKER_PIDS[@]}"; do
        kill "$pid" 2>/dev/null || true
    done
    wait 2>/dev/null || true
}

for BSIZE in "${BATCH_SIZES[@]}"; do
    echo "============================================"
    echo "Running benchmark: batch_size=$BSIZE"
    echo "============================================"

    # Kill leftover processes from prior runs
    for port in 7000 7001 7002 7003 8000 8001 8002 8003 8888 9999 8887; do
        pid=$(lsof -ti :$port 2>/dev/null || true)
        if [ -n "$pid" ]; then
            kill $pid 2>/dev/null || true
        fi
    done
    sleep 2

    export BENCH_BATCH_SIZE="$BSIZE"

    COORD_LOG="$LOG_DIR/sweep_${BSIZE}_coordinator.log"
    WORKER_PIDS=()

    START_TIME=$(date +%s)

    # 1. Start Coordinator
    "$PROJECT_ROOT/bin/coordinator" > "$COORD_LOG" 2>&1 &
    COORD_PID=$!
    sleep 2

    # 2. Start 4 Workers
    for i in $(seq 0 3); do
        DATA_PORT=$((7000 + i))
        STATE_PORT=$((8000 + i))
        WORKER_LOG="$LOG_DIR/worker_${i}_sweep_${BSIZE}.log"
        "$PROJECT_ROOT/bin/worker" "$DATA_PORT" "$STATE_PORT" > "$WORKER_LOG" 2>&1 &
        WORKER_PIDS+=($!)
    done

    # Wait for all 4 workers to register
    echo "  Waiting for all 4 workers to register..."
    for attempt in $(seq 1 15); do
        REGISTERED=$(grep -c "New Worker registered" "$COORD_LOG" 2>/dev/null | tr -d '\r\n' || echo "0")
        REGISTERED=${REGISTERED:-0}
        if [ "$REGISTERED" -ge 4 ]; then
            echo "  All 4 workers registered."
            break
        fi
        sleep 2
    done

    # 3. Deploy
    "$PROJECT_ROOT/bin/client" deploy > "$LOG_DIR/sweep_${BSIZE}_client.log" 2>&1 || true

    # 4. Let it run
    echo "  Letting benchmark run for ${BENCHMARK_DURATION}s (batch_size=$BSIZE)..."
    sleep "$BENCHMARK_DURATION"

    END_TIME=$(date +%s)
    TOTAL_TIME=$((END_TIME - START_TIME))

    # 5. Cleanup
    cleanup

    # 6. Parse metrics from SQLite
    METRIC_DB="$PROJECT_ROOT/data/metricDB/metricCollector.db"

    if [ -f "$METRIC_DB" ] && command -v sqlite3 &>/dev/null; then
        THROUGHPUT=$(sqlite3 "$METRIC_DB" \
            "SELECT COALESCE(printf('%.2f', AVG(metric_value)), '-1') FROM metrics WHERE metric_type='OutputRate';" \
            2>/dev/null || echo "-1")

        LATENCY_NS=$(sqlite3 "$METRIC_DB" \
            "SELECT COALESCE(printf('%.6f', AVG(metric_value)), '-1') FROM metrics WHERE metric_type='Latency.ProcessingTime';" \
            2>/dev/null || echo "-1")

        if [ "$LATENCY_NS" = "-1" ] || [ -z "$LATENCY_NS" ]; then
            LATENCY_MS="-1"
        else
            LATENCY_MS=$(awk "BEGIN { printf \"%.2f\", $LATENCY_NS / 1000000 }")
        fi

        sqlite3 "$METRIC_DB" "DELETE FROM metrics;" 2>/dev/null || true
    else
        echo "  WARNING: sqlite3 not found or metric DB missing — metrics unavailable"
        THROUGHPUT="-1"
        LATENCY_MS="-1"
    fi

    # 7. Append CSV row
    echo "${BSIZE},${THROUGHPUT},${LATENCY_MS},${TOTAL_TIME}" >> "$CSV_FILE"

    echo "  Result: batch_size=${BSIZE}, throughput=${THROUGHPUT} recs/s, latency=${LATENCY_MS} ms, time=${TOTAL_TIME}s"
    echo ""

    sleep 3
done

echo "============================================"
echo "Batch sweep complete. Results in: $CSV_FILE"
echo "============================================"
