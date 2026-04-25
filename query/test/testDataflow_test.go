package test

import (
	"io"
	"log"
	"os"
	"testing"
	"time"

	"github.com/CS-551/HoloStream/api/dataflow"
	"github.com/CS-551/HoloStream/internal/configuration"
	testutils "github.com/CS-551/HoloStream/test/testUtils"
)

func runExperiment(reuse string, mode string, cacheMode string, metricsDir string) {
	config := configuration.ReadConfig("../../config.yaml")
	config.StateCacheMode = cacheMode

	_, _, _ = testutils.DeployJob(3, func() *dataflow.Dataflow {
		return CreateTestDataflow(reuse, 1000, 30000, mode)
	}, config)

	log.Printf("[%s/%s/%s] Collecting metrics for 30 seconds...", reuse, mode, cacheMode)
	time.Sleep(30 * time.Second)
	saveMetrics(metricsDir)
	testutils.CleanUpDataFolder()
}

func TestHighReuse(t *testing.T) {
	config := configuration.ReadConfig("../../config.yaml")

	// modify to "readwrite", "appendonly", "appendwriteonly" accordingly
	mode := "readwrite"

	_, _, _ = testutils.DeployJob(3, func() *dataflow.Dataflow {
		return CreateTestDataflow("high", 1000, 30000, mode)
	}, config)

	log.Println("HighReuse! Collecting metrics for 30 seconds...")
	time.Sleep(30 * time.Second)
	// saveMetrics("../saved_metrics_high_reuse")
	// testutils.CleanUpDataFolder()
}

func TestLowReuse(t *testing.T) {
	config := configuration.ReadConfig("../../config.yaml")

	// modify to "readwrite", "appendonly", "appendwriteonly" accordingly
	mode := "readwrite"

	_, _, _ = testutils.DeployJob(3, func() *dataflow.Dataflow {
		return CreateTestDataflow("low", 1000, 30000, mode)
	}, config)

	log.Println("LowReuse! Collecting metrics for 30 seconds...")
	time.Sleep(30 * time.Second)
	// saveMetrics("../saved_metrics_low_reuse")
	// testutils.CleanUpDataFolder()
}

// can't figure out how to run all tests consequtively since cleanup deletes directories, and even
// if I recreate them, I think I need to init them elsewhere in Pebble or metricCollector.
// just running them individually for now.

func TestHighReuseReadWriteEnabled(t *testing.T) {
	runExperiment("high", "readwrite", "batch", "../savedresults/high_reuse_readwrite_enabled")
	testutils.CleanUpDataFolder()
}

func TestHighReuseReadWriteDisabled(t *testing.T) {
	runExperiment("high", "readwrite", "disabled", "../savedresults/high_reuse_readwrite_disabled")
	testutils.CleanUpDataFolder()
}

func TestLowReuseReadWriteEnabled(t *testing.T) {
	runExperiment("low", "readwrite", "batch", "../savedresults/low_reuse_readwrite_enabled")
	testutils.CleanUpDataFolder()
}

func TestLowReuseReadWriteDisabled(t *testing.T) {
	runExperiment("low", "readwrite", "disabled", "../savedresults/low_reuse_readwrite_disabled")
	testutils.CleanUpDataFolder()
}

func TestHighReuseAppendOnlyEnabled(t *testing.T) {
	runExperiment("high", "appendonly", "batch", "../savedresults/high_reuse_appendonly_enabled")
	testutils.CleanUpDataFolder()
}

func TestHighReuseAppendOnlyDisabled(t *testing.T) {
	runExperiment("high", "appendonly", "disabled", "../savedresults/high_reuse_appendonly_disabled")
	testutils.CleanUpDataFolder()
}

func TestHighReuseAppendWriteOnlyEnabled(t *testing.T) {
	runExperiment("high", "appendwriteonly", "batch", "../savedresults/high_reuse_appendwriteonly_enabled")
	testutils.CleanUpDataFolder()
}

func TestHighReuseAppendWriteOnlyDisabled(t *testing.T) {
	runExperiment("high", "appendwriteonly", "disabled", "../savedresults/high_reuse_appendwriteonly_disabled")
	testutils.CleanUpDataFolder()
}

func TestHighReuseReadWriteCrossBatch(t *testing.T) {
	runExperiment("high", "readwrite", "cross-batch", "../savedresults/high_reuse_readwrite_crossbatch")
	testutils.CleanUpDataFolder()
}

func saveMetrics(dir string) {
	err := os.MkdirAll(dir, os.ModePerm)
	if err != nil {
		log.Printf("Failed to create dir %s: %v", dir, err)
	}
	copyFile("./data/metricDB/metricCollector.db", dir+"/metricCollector.db")
	copyFile("./data/metricDB/metricCollector.db-wal", dir+"/metricCollector.db-wal")
	copyFile("./data/metricDB/metricCollector.db-shm", dir+"/metricCollector.db-shm")
}

func copyFile(src, dst string) {
	sourceFile, err := os.Open(src)
	if err != nil {
		log.Printf("Failed to open source file %s: %v", src, err)
		return
	}
	defer sourceFile.Close()

	destFile, err := os.Create(dst)
	if err != nil {
		log.Printf("Failed to create dest file %s: %v", dst, err)
		return
	}
	defer destFile.Close()

	_, err = io.Copy(destFile, sourceFile)
	if err != nil {
		log.Printf("Failed to copy %s to %s: %v", src, dst, err)
	}
}
