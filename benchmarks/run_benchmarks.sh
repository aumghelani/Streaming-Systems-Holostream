#!/usr/bin/env bash
# run_benchmarks.sh — runs 4 benchmark combinations (cache strategy x compute mode)
# and collects throughput/latency metrics from coordinator logs into a CSV.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
LOG_DIR="$SCRIPT_DIR/logs"
CSV_FILE="$SCRIPT_DIR/results.csv"

# Duration in seconds to let each benchmark run before collecting metrics
BENCHMARK_DURATION=${BENCHMARK_DURATION:-60}

mkdir -p "$LOG_DIR"

# Write CSV header if the file does not already exist
if [ ! -f "$CSV_FILE" ]; then
    echo "strategy,compute_mode,throughput_recs_per_sec,avg_batch_latency_ms,total_time_sec" > "$CSV_FILE"
fi

# Combinations to test
STRATEGIES=("standard_caching" "cache_disabled")
COMPUTE_MODES=("low" "high")

cleanup() {
    # Kill all background processes spawned by this script
    echo "  Cleaning up processes..."
    kill $COORD_PID 2>/dev/null || true
    for pid in "${WORKER_PIDS[@]}"; do
        kill "$pid" 2>/dev/null || true
    done
    wait 2>/dev/null || true
}

for strategy in "${STRATEGIES[@]}"; do
    for compute_mode in "${COMPUTE_MODES[@]}"; do
        COMBO="${strategy}_${compute_mode}"
        echo "============================================"
        echo "Running benchmark: strategy=$strategy  compute_mode=$compute_mode"
        echo "============================================"

        # Kill any leftover processes from prior runs on our ports
        for port in 7000 7001 7002 7003 8000 8001 8002 8003 8888 9999 8887; do
            pid=$(lsof -ti :$port 2>/dev/null || true)
            if [ -n "$pid" ]; then
                kill $pid 2>/dev/null || true
            fi
        done
        sleep 2

        COORD_LOG="$LOG_DIR/${COMBO}_coordinator.log"
        WORKER_PIDS=()

        START_TIME=$(date +%s)

        # 1. Start Coordinator
        "$PROJECT_ROOT/bin/coordinator" > "$COORD_LOG" 2>&1 &
        COORD_PID=$!
        sleep 2  # allow coordinator to bind ports

        # 2. Start 4 Workers on sequential ports
        for i in $(seq 0 3); do
            DATA_PORT=$((7000 + i))
            STATE_PORT=$((8000 + i))
            WORKER_LOG="$LOG_DIR/worker_${i}_${COMBO}.log"
            "$PROJECT_ROOT/bin/worker" "$DATA_PORT" "$STATE_PORT" > "$WORKER_LOG" 2>&1 &
            WORKER_PIDS+=($!)
        done
        # Wait until all 4 workers have registered before deploying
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

        # 3. Deploy the dataflow
        "$PROJECT_ROOT/bin/client" deploy > "$LOG_DIR/${COMBO}_client.log" 2>&1 || true

        # 4. Let the benchmark run for the configured duration
        echo "  Letting benchmark run for ${BENCHMARK_DURATION}s..."
        sleep "$BENCHMARK_DURATION"

        END_TIME=$(date +%s)
        TOTAL_TIME=$((END_TIME - START_TIME))

        # 5. Kill coordinator and workers cleanly
        cleanup

        # 6. Parse metrics from SQLite database
        #    MetricCollector stores metrics in data/metricDB/metricCollector.db
        #    Table schema: metrics(operator_id, timestamp, metric_type, metric_value)
        #    MetricTypes: "OutputRate" (records/sec), "Latency.ProcessingTime" (ns)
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

            # Clear metrics table for next run so results don't accumulate
            sqlite3 "$METRIC_DB" "DELETE FROM metrics;" 2>/dev/null || true
        else
            echo "  WARNING: sqlite3 not found or metric DB missing — metrics unavailable"
            THROUGHPUT="-1"
            LATENCY_MS="-1"
        fi

        # 7. Append CSV row
        echo "${strategy},${compute_mode},${THROUGHPUT},${LATENCY_MS},${TOTAL_TIME}" >> "$CSV_FILE"

        echo "  Result: throughput=${THROUGHPUT} recs/s, latency=${LATENCY_MS} ms, time=${TOTAL_TIME}s"
        echo ""

        # Brief pause between runs to ensure port cleanup
        sleep 3
    done
done

echo "============================================"
echo "All benchmarks complete. Results in: $CSV_FILE"
echo "============================================"
