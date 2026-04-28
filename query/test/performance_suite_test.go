package test

// performance_suite_test.go
//
// WHY: The project requires performance measurements comparing all 3 cache
// strategies (disabled, batch, cross-batch) across different workloads.
// This file provides a single entry point to run the full benchmark matrix
// and save results for each configuration into separate directories.
//
// WHAT IT DOES:
// - Defines an ExperimentConfig struct to parameterize each benchmark run.
// - Provides a runBenchmarkExperiment helper that deploys the full system
//   (coordinator + workers), runs for a set duration, and saves the SQLite
//   metrics DB to a unique results directory.
// - TestPerformanceSuiteAll runs the complete matrix:
//   3 cache modes x 2 reuse levels x 2 workload modes = 12 experiments.
// - Individual test functions are also provided so you can run specific
//   configurations using `go test -run TestPerf_CrossBatch_HighReuse_ReadWrite`.
//
// HOW TO RUN:
//   cd query/test
//   go test -v -run TestPerformanceSuiteAll -timeout 30m
//
// RESULTS:
//   Saved to ../savedresults/perf_<name>/metricCollector.db
//   Use benchmarks/analyze_metrics.py to generate comparison charts.

import (
	"fmt"
	"log"
	"testing"
	"time"

	"github.com/CS-551/HoloStream/api/dataflow"
	"github.com/CS-551/HoloStream/internal/configuration"
	testutils "github.com/CS-551/HoloStream/test/testUtils"
)

// ExperimentConfig holds all parameters for one benchmark run.
type ExperimentConfig struct {
	Name       string        // unique name for results directory
	CacheMode  string        // "disabled", "batch", "cross-batch"
	ReuseLevel string        // "high" (20 keys) or "low" (unique keys)
	Mode       string        // "readwrite", "appendonly", "appendwriteonly"
	EventRate  int           // records per second emitted by source
	MaxRecords int           // total records before source stops
	NumWorkers int           // number of worker processes
	Duration   time.Duration // how long to collect metrics
	BatchOverlap string
	EvictionPolicy string
	CacheCapacity int
	
}

// defaultExperiments returns the core benchmark matrix.
// Each configuration isolates one variable at a time so we can compare
// the effect of cache mode across workload characteristics.
func defaultExperiments() []ExperimentConfig {
	modes := []string{"disabled", "batch", "cross-batch"}
	reuse := []string{"high", "low"}
	workloads := []string{"readwrite", "appendonly"}

	var experiments []ExperimentConfig
	for _, cm := range modes {
		for _, r := range reuse {
			for _, w := range workloads {
				name := fmt.Sprintf("%s_%s_%s", cm, r, w)
				experiments = append(experiments, ExperimentConfig{
					Name:       name,
					CacheMode:  cm,
					ReuseLevel: r,
					Mode:       w,
					EventRate:  1000,
					MaxRecords: 30000,
					NumWorkers: 3,
					Duration:   30 * time.Second,
				})
			}
		}
	}
	return experiments
}

// runBenchmarkExperiment deploys the system, runs for the given duration,
// saves the metrics DB, and cleans up.
func runBenchmarkExperiment(t *testing.T, cfg ExperimentConfig) {
	t.Helper()

	config := configuration.ReadConfig("../../config.yaml")
	config.StateCacheMode = cfg.CacheMode

	resultsDir := fmt.Sprintf("../savedresults/perf_%s", cfg.Name)

	log.Printf("[PERF] Starting: %s (cache=%s, reuse=%s, mode=%s, rate=%d, workers=%d)",
		cfg.Name, cfg.CacheMode, cfg.ReuseLevel, cfg.Mode, cfg.EventRate, cfg.NumWorkers)

	_, _, _ = testutils.DeployJob(cfg.NumWorkers, func() *dataflow.Dataflow {
		return CreateTestDataflow(cfg.ReuseLevel, cfg.EventRate, cfg.MaxRecords, cfg.Mode)
	}, config)

	log.Printf("[PERF] %s: collecting metrics for %v...", cfg.Name, cfg.Duration)
	time.Sleep(cfg.Duration)

	saveMetrics(resultsDir)
	log.Printf("[PERF] %s: results saved to %s", cfg.Name, resultsDir)

	testutils.CleanUpDataFolder()
}

//// ADDING ADDITIONAL RUNEXPERIMENTS SPECIFICALLY FOR BATCH KEY OVERLAP HANDLING
func runBatchOverlapExperiment(t *testing.T, cfg ExperimentConfig) {
    t.Helper()

    config := configuration.ReadConfig("../../config.yaml")
    config.StateCacheMode = cfg.CacheMode
    
    config.CrossBatchCacheCapacity = cfg.CacheCapacity
    config.CrossBatchEvictionPolicy = cfg.EvictionPolicy

    resultsDir := fmt.Sprintf("../savedresults/perf_overlap_%s", cfg.Name)

    log.Printf("[BATCH-OVERLAP] Starting: %s (Overlap=%s, Policy=%s)", 
        cfg.Name, cfg.BatchOverlap, cfg.EvictionPolicy)

    _, _, _ = testutils.DeployJob(cfg.NumWorkers, func() *dataflow.Dataflow {
        return CreateTestDataflowBatchOverlap(
            cfg.ReuseLevel, 
            cfg.EventRate, 
            cfg.MaxRecords, 
            cfg.Mode, 
            cfg.BatchOverlap, 
            cfg.CacheCapacity,
        )
    }, config)

    log.Printf("[BATCH-OVERLAP] Collecting metrics for %v...", cfg.Duration)
    time.Sleep(cfg.Duration)

    saveMetrics(resultsDir)
    testutils.CleanUpDataFolder()
}

// ---------------------------------------------------------------------------
// Full suite: runs every configuration sequentially
// ---------------------------------------------------------------------------

// TestPerformanceSuiteAll runs the complete performance benchmark matrix.
// This takes approximately 6 minutes (12 experiments x 30 seconds each).
func TestPerformanceSuiteAll(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping performance suite in short mode")
	}

	experiments := defaultExperiments()

	for _, exp := range experiments {
		exp := exp // capture loop variable
		t.Run(exp.Name, func(t *testing.T) {
			runBenchmarkExperiment(t, exp)
		})
	}

	log.Println("[PERF] All experiments complete. Run benchmarks/analyze_metrics.py to generate charts.")
}

///// ADDING TEST SUITE FOR BATCH KEY OVERLAP 
func TestPerformanceBatchOverlapSuite(t *testing.T) {
    if testing.Short() {
        t.Skip("skipping overlap suite")
    }

    // 1. Define all the variables we want to compare
    cacheModes := []string{"disabled", "batch", "cross-batch"}
    overlaps := []string{"full", "partial", "none"}
    

    for _, cm := range cacheModes {
        for _, ov := range overlaps {
            // Create a unique name for the directory: e.g., "cross-batch_partial"
            name := fmt.Sprintf("%s_%s", cm, ov)
            
            t.Run(name, func(t *testing.T) {
                runBatchOverlapExperiment(t, ExperimentConfig{
                    Name:           name,
                    CacheMode:      cm,
                    ReuseLevel:     "high",
                    Mode:           "readwrite",
                    BatchOverlap:   ov,
                    CacheCapacity:  1000,
                    EvictionPolicy: "lru", 
                    EventRate:      2000,
                    MaxRecords:     60000,
                    NumWorkers:     3,
                    Duration:       35 * time.Second,
                })
            })
        }
    }
}

// ---------------------------------------------------------------------------
// Individual tests: run one configuration at a time
// ---------------------------------------------------------------------------

// TestPerf_Batch_HighReuse_ReadWrite measures standard batch caching with
// high key reuse and read-write state access.
func TestPerf_Batch_HighReuse_ReadWrite(t *testing.T) {
	runBenchmarkExperiment(t, ExperimentConfig{
		Name: "batch_high_readwrite", CacheMode: "batch",
		ReuseLevel: "high", Mode: "readwrite",
		EventRate: 1000, MaxRecords: 30000, NumWorkers: 3,
		Duration: 30 * time.Second,
	})
}

// TestPerf_Disabled_HighReuse_ReadWrite measures cache-disabled mode with
// high key reuse. We expect per-record backend access to be slower than
// batch caching when keys repeat frequently.
func TestPerf_Disabled_HighReuse_ReadWrite(t *testing.T) {
	runBenchmarkExperiment(t, ExperimentConfig{
		Name: "disabled_high_readwrite", CacheMode: "disabled",
		ReuseLevel: "high", Mode: "readwrite",
		EventRate: 1000, MaxRecords: 30000, NumWorkers: 3,
		Duration: 30 * time.Second,
	})
}

// TestPerf_CrossBatch_HighReuse_ReadWrite measures cross-batch caching with
// high key reuse. We expect the cache to warm up over batches and reduce
// backend fetches compared to standard batch mode.
func TestPerf_CrossBatch_HighReuse_ReadWrite(t *testing.T) {
	runBenchmarkExperiment(t, ExperimentConfig{
		Name: "crossbatch_high_readwrite", CacheMode: "cross-batch",
		ReuseLevel: "high", Mode: "readwrite",
		EventRate: 1000, MaxRecords: 30000, NumWorkers: 3,
		Duration: 30 * time.Second,
	})
}

// TestPerf_Batch_LowReuse_ReadWrite measures batch caching with low key
// reuse (unique keys). Deduplication benefit is minimal here.
func TestPerf_Batch_LowReuse_ReadWrite(t *testing.T) {
	runBenchmarkExperiment(t, ExperimentConfig{
		Name: "batch_low_readwrite", CacheMode: "batch",
		ReuseLevel: "low", Mode: "readwrite",
		EventRate: 1000, MaxRecords: 30000, NumWorkers: 3,
		Duration: 30 * time.Second,
	})
}

// TestPerf_Disabled_LowReuse_ReadWrite measures cache-disabled mode with
// low key reuse. With unique keys, cache overhead may outweigh its benefit.
func TestPerf_Disabled_LowReuse_ReadWrite(t *testing.T) {
	runBenchmarkExperiment(t, ExperimentConfig{
		Name: "disabled_low_readwrite", CacheMode: "disabled",
		ReuseLevel: "low", Mode: "readwrite",
		EventRate: 1000, MaxRecords: 30000, NumWorkers: 3,
		Duration: 30 * time.Second,
	})
}

// TestPerf_CrossBatch_LowReuse_ReadWrite measures cross-batch caching with
// unique keys. Cache misses will be high since keys rarely repeat.
func TestPerf_CrossBatch_LowReuse_ReadWrite(t *testing.T) {
	runBenchmarkExperiment(t, ExperimentConfig{
		Name: "crossbatch_low_readwrite", CacheMode: "cross-batch",
		ReuseLevel: "low", Mode: "readwrite",
		EventRate: 1000, MaxRecords: 30000, NumWorkers: 3,
		Duration: 30 * time.Second,
	})
}

// TestPerf_ThreeModes_HighReuse_AppendOnly compares all 3 modes on
// append-only workloads where state grows over time.
func TestPerf_ThreeModes_HighReuse_AppendOnly(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping in short mode")
	}

	configs := []ExperimentConfig{
		{Name: "batch_high_appendonly", CacheMode: "batch", ReuseLevel: "high", Mode: "appendonly",
			EventRate: 1000, MaxRecords: 30000, NumWorkers: 3, Duration: 30 * time.Second},
		{Name: "disabled_high_appendonly", CacheMode: "disabled", ReuseLevel: "high", Mode: "appendonly",
			EventRate: 1000, MaxRecords: 30000, NumWorkers: 3, Duration: 30 * time.Second},
		{Name: "crossbatch_high_appendonly", CacheMode: "cross-batch", ReuseLevel: "high", Mode: "appendonly",
			EventRate: 1000, MaxRecords: 30000, NumWorkers: 3, Duration: 30 * time.Second},
	}

	for _, cfg := range configs {
		cfg := cfg
		t.Run(cfg.Name, func(t *testing.T) {
			runBenchmarkExperiment(t, cfg)
		})
	}
}

// TestPerf_HighRate_CrossBatch tests cross-batch at a higher event rate
// (5000 events/sec) to see how prefetching scales under load.
func TestPerf_HighRate_CrossBatch(t *testing.T) {
	runBenchmarkExperiment(t, ExperimentConfig{
		Name: "crossbatch_high_readwrite_5k", CacheMode: "cross-batch",
		ReuseLevel: "high", Mode: "readwrite",
		EventRate: 5000, MaxRecords: 150000, NumWorkers: 3,
		Duration: 30 * time.Second,
	})
}

// TestPerf_HighRate_Batch tests batch mode at 5000 events/sec for comparison.
func TestPerf_HighRate_Batch(t *testing.T) {
	runBenchmarkExperiment(t, ExperimentConfig{
		Name: "batch_high_readwrite_5k", CacheMode: "batch",
		ReuseLevel: "high", Mode: "readwrite",
		EventRate: 5000, MaxRecords: 150000, NumWorkers: 3,
		Duration: 30 * time.Second,
	})
}
