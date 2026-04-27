#!/usr/bin/env bash
#
# run_all_perf.sh
#
# WHY: Runs the entire performance benchmark matrix (3 cache modes x 2 reuse
# levels x 2 workloads = 12 configs) ONE AT A TIME. We can't use a single
# `go test -run TestPerformanceSuiteAll` invocation because the in-process
# coordinator/worker port cleanup between subtests is unreliable — sequential
# tests in the same process trip on stale TCP ports. Running each test as a
# separate `go test` invocation guarantees fresh ports and clean state.
#
# WHAT IT DOES:
#   1. Sets PATH to use MSYS2 GCC (fixes Windows DLL conflict)
#   2. Cleans up any stale data folder
#   3. Runs each performance test individually with a sleep between runs
#   4. Tracks pass/fail counts and writes a results log
#   5. Runs the Python analyzer at the end to generate CSVs and charts
#
# HOW TO RUN:
#   bash benchmarks/run_all_perf.sh
#
# OUTPUT:
#   benchmarks/perf_run_results.txt  - full pass/fail log
#   benchmarks/summary.csv           - per-experiment metrics summary
#   graphs/perf_*.png                - comparison charts

set -u

# ---------------------------------------------------------------------------
# Setup
# ---------------------------------------------------------------------------

# Fix Windows GCC DLL conflict by prepending MSYS2's MinGW to PATH.
# On Linux/CloudLab this line is a no-op since /c/msys64 doesn't exist.
export PATH="/c/msys64/mingw64/bin:$PATH"

# Move to project root regardless of where the script is invoked from
SCRIPT_DIR="$( cd "$( dirname "${BASH_SOURCE[0]}" )" &> /dev/null && pwd )"
cd "$SCRIPT_DIR/.."

RESULTS_LOG="benchmarks/perf_run_results.txt"
RESULTS_DIR="query/savedresults"
SLEEP_BETWEEN=3

# Initialize log
echo "=== Performance Benchmark Run ===" > "$RESULTS_LOG"
echo "Date: $(date)" >> "$RESULTS_LOG"
echo "" >> "$RESULTS_LOG"

# ---------------------------------------------------------------------------
# All performance test functions to run
# ---------------------------------------------------------------------------
#
# Each entry maps to a `func TestPerf_*` in performance_suite_test.go.
# Adding a new test here will include it in the next run automatically.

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
# Run each test individually
# ---------------------------------------------------------------------------

PASS_COUNT=0
FAIL_COUNT=0
TOTAL=${#PERF_TESTS[@]}

echo "Running $TOTAL performance experiments..."
echo "Estimated time: $((TOTAL * 35)) seconds"
echo ""

for TEST_NAME in "${PERF_TESTS[@]}"; do
  echo "----------------------------------------"
  echo "[$((PASS_COUNT + FAIL_COUNT + 1))/$TOTAL] $TEST_NAME"
  echo "----------------------------------------"

  # Run from query/test/ subdirectory (the test package location)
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

  # Pause to let TCP ports release before the next experiment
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
# Run analysis script
# ---------------------------------------------------------------------------

echo ""
echo "Running analysis on $RESULTS_DIR..."

if command -v python > /dev/null 2>&1; then
  python benchmarks/analyze_metrics.py --results-dir "$RESULTS_DIR" 2>&1 | tee -a "$RESULTS_LOG"
elif command -v python3 > /dev/null 2>&1; then
  python3 benchmarks/analyze_metrics.py --results-dir "$RESULTS_DIR" 2>&1 | tee -a "$RESULTS_LOG"
else
  echo "[WARN] Python not found — skipping analysis. Run manually:"
  echo "       python benchmarks/analyze_metrics.py --results-dir $RESULTS_DIR"
fi

echo ""
echo "Done. See $RESULTS_LOG for the full log."
echo "      benchmarks/summary.csv for the metrics CSV."
echo "      graphs/ for the comparison charts."

# Exit non-zero if any test failed (useful for CI)
if [ $FAIL_COUNT -gt 0 ]; then
  exit 1
fi
exit 0
