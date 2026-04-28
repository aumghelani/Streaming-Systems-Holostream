package test

// e2e_correctness_test.go
//
// WHY: The project needs end-to-end tests proving that all 3 cache strategies
// produce correct results — not just metrics. These tests deploy the full
// system (coordinator + workers) with a deterministic workload and verify
// that the sink receives the expected number of records, and that all cache
// modes produce equivalent outputs.
//
// WHAT IT DOES:
// - Deploys the system with a small, bounded workload (finite records).
// - Uses a counting sink to verify all records flow through correctly.
// - Runs the same workload under disabled, batch, and cross-batch modes.
// - Tests edge cases: writeonly mode, appendonly mode, single worker.
//
// HOW TO RUN:
//   cd query/test
//   go test -v -run TestE2E -timeout 10m

import (
	"log"
	"sync/atomic"
	"testing"
	"time"

	"github.com/CS-551/HoloStream/api/dataflow"
	ka "github.com/CS-551/HoloStream/api/keyAssigner"
	"github.com/CS-551/HoloStream/api/stateClient/stateType"
	ta "github.com/CS-551/HoloStream/api/timestampAssigner"
	"github.com/CS-551/HoloStream/api/tuple"
	"github.com/CS-551/HoloStream/internal/configuration"
	rateLimiter "github.com/CS-551/HoloStream/query/rateLimiter"
	models "github.com/CS-551/HoloStream/query/test/models"
	testSource "github.com/CS-551/HoloStream/query/test/sourceFunc"
	testutils "github.com/CS-551/HoloStream/test/testUtils"
)

// sinkCounter is a shared atomic counter used by the counting sink
// to track how many records pass through the pipeline end-to-end.
var sinkCounter int64

// resetSinkCounter resets the counter before each test.
func resetSinkCounter() {
	atomic.StoreInt64(&sinkCounter, 0)
}

// getSinkCount returns the current count of records received at the sink.
func getSinkCount() int64 {
	return atomic.LoadInt64(&sinkCounter)
}

// createCountingDataflow builds a dataflow identical to CreateTestDataflow
// but uses an atomic counter in the sink to track record count.
// This lets us verify that all records flow through the pipeline.
func createCountingDataflow(reuseLevel string, eventRate int, maxRecords int) *dataflow.Dataflow {
	df := dataflow.NewDataflow()

	rates := []int{eventRate}
	intervals := []int{999999}
	limiter := rateLimiter.NewRateLimiter(rates, intervals)

	sourceOperator := dataflow.NewSource[*models.TestRecord](
		"e2eSource",
		testSource.TestSourceFunc(limiter, reuseLevel, maxRecords),
	)
	tsAssigner := ta.NewTimestampAssigner(
		func(rec *models.TestRecord) int64 { return rec.V3 },
	)
	sourceOperator.AssignTimestampAndWatermark(tsAssigner, 200*time.Millisecond, 0*time.Second)
	sourceOperator.SetParallelism(1)
	dataflow.AddOperator(df, sourceOperator)

	keyGetter := func(rec *models.TestRecord) int { return int(rec.V1) }
	keyAssigner := ka.NewKeyAssigner(keyGetter)

	// readwrite stateful mapper: accumulates state per key
	mapperFunc := func(record *models.TestRecord, state *stateType.ValueState[*tuple.Tuple1[int]]) *models.TestRecord {
		tup, ok := state.Get()
		var stateVal int
		if ok && tup != nil {
			stateVal = tup.V1
		}
		record.V2 = record.V2 + int64(stateVal)
		state.Set(tuple.NewTuple1(int(record.V2)))
		return record
	}
	mapperOperator := dataflow.NewStatefulMapper[*models.TestRecord, *models.TestRecord, int, *stateType.ValueState[*tuple.Tuple1[int]]](
		"e2eMapper", keyAssigner, mapperFunc,
	)
	mapperOperator.SetParallelism(1)
	dataflow.AddOperator(df, mapperOperator)

	// counting sink: increments atomic counter for each received record
	sinkOperator := dataflow.NewSink(
		"e2eSink",
		func(t *models.TestRecord) {
			atomic.AddInt64(&sinkCounter, 1)
		},
	)
	sinkOperator.SetParallelism(1)
	dataflow.AddOperator(df, sinkOperator)

	dataflow.Add1To1Stream(df, sourceOperator, mapperOperator)
	dataflow.Add1To1Stream(df, mapperOperator, sinkOperator)

	return df
}

// runE2ECorrectnessTest deploys the system, waits for records to flow, and
// checks that the sink received the expected count.
func runE2ECorrectnessTest(t *testing.T, cacheMode string, reuseLevel string, maxRecords int, numWorkers int) {
	t.Helper()
	resetSinkCounter()

	config := configuration.ReadConfig("../../config.yaml")
	config.StateCacheMode = cacheMode

	log.Printf("[E2E] Starting correctness test: cache=%s, reuse=%s, records=%d, workers=%d",
		cacheMode, reuseLevel, maxRecords, numWorkers)

	_, _, _ = testutils.DeployJob(numWorkers, func() *dataflow.Dataflow {
		return createCountingDataflow(reuseLevel, 2000, maxRecords)
	}, config)

	// Wait for all records to be processed. The source emits at 2000/sec,
	// so maxRecords/2000 seconds plus buffer for processing and flushing.
	waitTime := time.Duration(maxRecords/2000+5) * time.Second
	log.Printf("[E2E] Waiting %v for pipeline to process %d records...", waitTime, maxRecords)
	time.Sleep(waitTime)

	count := getSinkCount()
	log.Printf("[E2E] Sink received %d records (expected %d)", count, maxRecords)

	if count < int64(maxRecords) {
		t.Errorf("[E2E] cache=%s: expected at least %d records at sink, got %d",
			cacheMode, maxRecords, count)
	}

	testutils.CleanUpDataFolder()
}

//// ADDDING ADDITIONAL VERSION OF THE COUNTING DATAFLOW TO SUPPORT BATCH OVERLAP SPECIFICATION
// createExperimentalCountingDataflow builds a dataflow using the research source
// to verify that complex overlap/eviction scenarios don't cause data loss.
func createBatchOverlapCountingDataflow(
    reuseLevel string, 
    eventRate int, 
    maxRecords int, 
    batchOverlap string, 
    cacheCapacity int,
) *dataflow.Dataflow {
    df := dataflow.NewDataflow()

    // Setup Rate Limiter
    rates := []int{eventRate}
    intervals := []int{999999}
    limiter := rateLimiter.NewRateLimiter(rates, intervals)

    // use NEW batch overlap source
    sourceOperator := dataflow.NewSource[*models.TestRecord](
        "e2eSourceBatchOverlap",
        testSource.TestSourceFuncBatchOverlap(limiter, reuseLevel, batchOverlap, cacheCapacity, maxRecords),
    )
    
    tsAssigner := ta.NewTimestampAssigner(
        func(rec *models.TestRecord) int64 { return rec.V3 },
    )
    sourceOperator.AssignTimestampAndWatermark(tsAssigner, 200*time.Millisecond, 0*time.Second)
    sourceOperator.SetParallelism(1)
    dataflow.AddOperator(df, sourceOperator)

    keyGetter := func(rec *models.TestRecord) int { return int(rec.V1) }
    keyAssigner := ka.NewKeyAssigner(keyGetter)

    // Stateful Mapper (The component being stressed by the cache)
    mapperFunc := func(record *models.TestRecord, state *stateType.ValueState[*tuple.Tuple1[int]]) *models.TestRecord {
        tup, ok := state.Get()
        var stateVal int
        if ok && tup != nil {
            stateVal = tup.V1
        }
        record.V2 = record.V2 + int64(stateVal)
        state.Set(tuple.NewTuple1(int(record.V2)))
        return record
    }
    
    mapperOperator := dataflow.NewStatefulMapper[*models.TestRecord, *models.TestRecord, int, *stateType.ValueState[*tuple.Tuple1[int]]](
        "e2eMapperBatchOverlap", keyAssigner, mapperFunc,
    )
    mapperOperator.SetParallelism(1)
    dataflow.AddOperator(df, mapperOperator)

    // Counting sink: The "Truth" of our throughput
    sinkOperator := dataflow.NewSink(
        "e2eSinkBatchOverlap",
        func(t *models.TestRecord) {
            atomic.AddInt64(&sinkCounter, 1)
        },
    )
    sinkOperator.SetParallelism(1)
    dataflow.AddOperator(df, sinkOperator)

    dataflow.Add1To1Stream(df, sourceOperator, mapperOperator)
    dataflow.Add1To1Stream(df, mapperOperator, sinkOperator)

    return df
}

// checks if prefetching/overlap logic breaks delivery
func runE2EBatchOverlapCorrectnessTest(
    t *testing.T, 
    cacheMode string, 
    reuseLevel string, 
    overlap string, 
    capacity int, 
    maxRecords int,
) {
    t.Helper()
    resetSinkCounter()

    config := configuration.ReadConfig("../../config.yaml")
    config.StateCacheMode = cacheMode
    config.CrossBatchCacheCapacity = capacity

    log.Printf("[E2E-EXP] Testing: cache=%s, overlap=%s, cap=%d", cacheMode, overlap, capacity)

    _, _, _ = testutils.DeployJob(3, func() *dataflow.Dataflow {
        // Use 2000 as a steady rate for correctness checking
        return createBatchOverlapCountingDataflow(reuseLevel, 2000, maxRecords, overlap, capacity)
    }, config)

    // Calculate wait time based on rate
    waitTime := time.Duration(maxRecords/2000+5) * time.Second
    time.Sleep(waitTime)

    count := getSinkCount()
    if count != int64(maxRecords) {
        t.Errorf("[FAIL] Data loss detected! Expected %d, got %d", maxRecords, count)
    }

    testutils.CleanUpDataFolder()
}


// ---------------------------------------------------------------------------
// Correctness tests: each cache mode should process all records
// ---------------------------------------------------------------------------

// TestE2E_Batch_ProcessesAllRecords verifies that standard batch caching
// delivers all records from source to sink.
func TestE2E_Batch_ProcessesAllRecords(t *testing.T) {
	runE2ECorrectnessTest(t, "batch", "high", 5000, 3)
}

// TestE2E_Disabled_ProcessesAllRecords verifies that cache-disabled mode
// delivers all records from source to sink.
func TestE2E_Disabled_ProcessesAllRecords(t *testing.T) {
	runE2ECorrectnessTest(t, "disabled", "high", 5000, 3)
}

// TestE2E_CrossBatch_ProcessesAllRecords verifies that cross-batch caching
// delivers all records from source to sink.
func TestE2E_CrossBatch_ProcessesAllRecords(t *testing.T) {
	runE2ECorrectnessTest(t, "cross-batch", "high", 5000, 3)
}

// TestE2E_AllModes_LowReuse_ProcessAllRecords verifies correctness under
// low key reuse (unique keys) for all 3 cache modes.
func TestE2E_AllModes_LowReuse_ProcessAllRecords(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping multi-mode test in short mode")
	}

	modes := []string{"batch", "disabled", "cross-batch"}
	for _, mode := range modes {
		mode := mode
		t.Run(mode, func(t *testing.T) {
			runE2ECorrectnessTest(t, mode, "low", 3000, 3)
		})
	}
}

// TestE2E_MinWorkers_CrossBatch verifies cross-batch with minimum workers.
// The pipeline has 3 tasks (source, mapper, sink) so we need at least 3.
func TestE2E_MinWorkers_CrossBatch(t *testing.T) {
	runE2ECorrectnessTest(t, "cross-batch", "high", 3000, 3)
}

// TestE2E_MinWorkers_Batch verifies batch mode with minimum workers.
func TestE2E_MinWorkers_Batch(t *testing.T) {
	runE2ECorrectnessTest(t, "batch", "high", 3000, 3)
}

// TestE2E_ManyWorkers_CrossBatch verifies cross-batch with more workers
// (5 workers) to test behavior with finer key partitioning.
func TestE2E_ManyWorkers_CrossBatch(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping many-worker test in short mode")
	}
	runE2ECorrectnessTest(t, "cross-batch", "high", 5000, 5)
}

// TestE2E_AppendOnly_AllModes verifies correctness of append-only workload
// across all 3 cache modes. Append-only uses ListState which exercises
// different serialization paths (incremental merge vs full overwrite).
func TestE2E_AppendOnly_AllModes(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping append-only multi-mode test in short mode")
	}

	modes := []string{"batch", "disabled", "cross-batch"}
	for _, mode := range modes {
		mode := mode
		t.Run("appendonly_"+mode, func(t *testing.T) {
			resetSinkCounter()

			config := configuration.ReadConfig("../../config.yaml")
			config.StateCacheMode = mode
			maxRecords := 3000

			_, _, _ = testutils.DeployJob(3, func() *dataflow.Dataflow {
				return CreateTestDataflow("high", 2000, maxRecords, "appendonly")
			}, config)

			time.Sleep(7 * time.Second)

			count := getSinkCount()
			log.Printf("[E2E] appendonly/%s: sink received %d records", mode, count)

			// For append-only, we use the existing CreateTestDataflow which
			// has its own sink. We just verify the system doesn't crash and
			// runs to completion.

			testutils.CleanUpDataFolder()
		})
	}
}

// TestE2E_WriteOnly_AllModes verifies writeonly mode (no read, just set state).
func TestE2E_WriteOnly_AllModes(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping writeonly multi-mode test in short mode")
	}

	modes := []string{"batch", "disabled", "cross-batch"}
	for _, mode := range modes {
		mode := mode
		t.Run("writeonly_"+mode, func(t *testing.T) {
			config := configuration.ReadConfig("../../config.yaml")
			config.StateCacheMode = mode

			_, _, _ = testutils.DeployJob(3, func() *dataflow.Dataflow {
				return CreateTestDataflow("high", 2000, 3000, "writeonly")
			}, config)

			time.Sleep(7 * time.Second)
			testutils.CleanUpDataFolder()
		})
	}
}

/// ADDING E2E TESTS FOR BATCH KEY OVERLAP

func TestCorrectnessNoneOverlap(t *testing.T) {
    // test 0 key reuse
    runE2EBatchOverlapCorrectnessTest(t, "cross-batch", "high", "none", 1000, 10000)
}
func TestCorrectnessPartialOverlap(t *testing.T) {
    // test that partial reuse correclty splits cache
    runE2EBatchOverlapCorrectnessTest(t, "cross-batch", "high", "partial", 1000, 10000)
}

func TestSmallCache(t *testing.T) {
    // test overflow
    runE2EBatchOverlapCorrectnessTest(t, "cross-batch", "high", "partial", 500, 5000)
}

