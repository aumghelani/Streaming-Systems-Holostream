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

func TestHighReuse(t *testing.T) {
	config := configuration.ReadConfig()
	// config.MetricsInterval = 1 * time.Second

	_, _, _ = testutils.DeployJob(3, func() *dataflow.Dataflow {
		return CreateTestDataflow("high", 1000, 30000)
	}, config)

	log.Println("HighReuse! Collecting metrics for 30 seconds...")
	time.Sleep(30 * time.Second)
	// saveMetrics("../saved_metrics_high_reuse")
	// testutils.CleanUpDataFolder()
}

func TestLowReuse(t *testing.T) {
	config := configuration.ReadConfig()
	// config.MetricsInterval = 1 * time.Second

	_, _, _ = testutils.DeployJob(3, func() *dataflow.Dataflow {
		return CreateTestDataflow("low", 1000, 30000)
	}, config)

	log.Println("LowReuse! Collecting metrics for 30 seconds...")
	time.Sleep(30 * time.Second)
	// saveMetrics("../saved_metrics_low_reuse")
	// testutils.CleanUpDataFolder()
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
