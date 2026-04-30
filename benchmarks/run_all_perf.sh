#!/usr/bin/env bash
#
# benchmarks/run_all_perf.sh
#
# WHY: Runs the local in-process performance test suite. Each `go test`
# invocation deploys an in-process coordinator + workers and saves a
# metricCollector.db per experiment. We run each test as a SEPARATE
# `go test` process because sequential subtests in the same process trip
# on stale TCP ports (the in-process workers reuse 9001-9006).
#
# WHAT: Iterates over the test names in PERF_TESTS, runs each one with
# pause between, then runs analyze_metrics.py to produce CSV + charts.
#
# HOW: bash benchmarks/run_all_perf.sh
#
# OUTPUT:
#   benchmarks/perf_run_results.txt  - pass/fail log
#   benchmarks/summary.csv           - per-experiment metrics
#   graphs/perf_*.png                - comparison charts
#   query/savedresults/perf_*/       - raw SQLite metric DBs

set -u

# ---------------------------------------------------------------------------
# Setup
# ---------------------------------------------------------------------------

# On Windows the MSYS2 GCC must come before Git's MinGW in PATH so cgo works.
# On Linux/CloudLab this line is harmless (the directory doesn't exist).
export PATH="/c/msys64/mingw64/bin:$PATH"

SCRIPT_DIR="$( cd "$( dirname "${BASH_SOURCE[0]}" )" &> /dev/null && pwd )"
cd "$SCRIPT_DIR/.."

RESULTS_LOG="benchmarks/perf_run_results.txt"
RESULTS_DIR="query/savedresults"
SLEEP_BETWEEN=3

mkdir -p "$RESULTS_DIR"

{
  echo "=== Local Performance Benchmark Run ==="
  echo "Date: $(date)"
  echo "Branch: $(git branch --show-current 2>/dev/null || echo unknown)"
  echo ""
} > "$RESULTS_LOG"

# ---------------------------------------------------------------------------
# Tests to run (one per `go test` invocation, ports get fresh state)
# ---------------------------------------------------------------------------

PERF_TESTS=(
  "TestPerf_Batch_HighReuse_ReadWrite"
  "TestPerf_Disabled_HighReuse_ReadWrite"
  "TestPerf_CrossBatch_HighReuse_ReadWrite"
  "TestPerf_Batch_LowReuse_ReadWrite"
  "TestPerf_Disabled_LowReuse_ReadWrite"
  "TestPerf_CrossBatch_LowReuse_ReadWrite"
  "TestPerf_HighRate_Batch"
  "TestPerf_HighRate_CrossBatch"
)

# ---------------------------------------------------------------------------
# Run loop
# ---------------------------------------------------------------------------

PASS_COUNT=0
FAIL_COUNT=0
TOTAL=${#PERF_TESTS[@]}

echo "Running $TOTAL local performance experiments..."
echo "Estimated time: $((TOTAL * 35)) seconds"
echo ""

for TEST_NAME in "${PERF_TESTS[@]}"; do
  echo "----------------------------------------"
  echo "[$((PASS_COUNT + FAIL_COUNT + 1))/$TOTAL] $TEST_NAME"
  echo "----------------------------------------"

  pushd query/test > /dev/null

  if go test -v -run "^${TEST_NAME}$" -timeout 3m 2>&1 | tee /tmp/perf_test_output.txt | grep -E "^(--- |PASS|FAIL|\[PERF\])"; then
    if grep -q "^--- PASS" /tmp/perf_test_output.txt; then
      PASS_COUNT=$((PASS_COUNT + 1))
      echo "[$TEST_NAME] PASS" >> "../../$RESULTS_LOG"
    else
      FAIL_COUNT=$((FAIL_COUNT + 1))
      echo "[$TEST_NAME] FAIL" >> "../../$RESULTS_LOG"
    fi
  else
    FAIL_COUNT=$((FAIL_COUNT + 1))
    echo "[$TEST_NAME] FAIL (test command errored)" >> "../../$RESULTS_LOG"
  fi

  popd > /dev/null
  sleep $SLEEP_BETWEEN
done

# ---------------------------------------------------------------------------
# Summary
# ---------------------------------------------------------------------------

echo ""
echo "========================================"
echo "Results: $PASS_COUNT/$TOTAL passed, $FAIL_COUNT failed"
echo "========================================"

{
  echo ""
  echo "=== Summary ==="
  echo "Total: $TOTAL"
  echo "Passed: $PASS_COUNT"
  echo "Failed: $FAIL_COUNT"
} >> "$RESULTS_LOG"

# ---------------------------------------------------------------------------
# Run analysis
# ---------------------------------------------------------------------------

echo ""
echo "Running analysis on $RESULTS_DIR..."

PYTHON_CMD=""
if command -v python > /dev/null 2>&1; then
  PYTHON_CMD="python"
elif command -v python3 > /dev/null 2>&1; then
  PYTHON_CMD="python3"
fi

if [ -n "$PYTHON_CMD" ]; then
  $PYTHON_CMD benchmarks/analyze_metrics.py --results-dir "$RESULTS_DIR" 2>&1 | tee -a "$RESULTS_LOG"
else
  echo "[WARN] Python not found - skipping analysis. Run manually:"
  echo "       python benchmarks/analyze_metrics.py --results-dir $RESULTS_DIR"
fi

echo ""
echo "Done. See:"
echo "  $RESULTS_LOG    - pass/fail log"
echo "  benchmarks/summary.csv - metrics CSV"
echo "  graphs/         - comparison charts"

if [ $FAIL_COUNT -gt 0 ]; then
  exit 1
fi
exit 0
