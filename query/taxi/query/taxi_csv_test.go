package taxi

import (
	"log"
	"os"
	"testing"
	"time"

	"github.com/CS-551/HoloStream/api/dataflow"
	"github.com/CS-551/HoloStream/internal/configuration"
	testutils "github.com/CS-551/HoloStream/test/testUtils"
)

func TestTaxiCSVMetrics(t *testing.T) {
	config := configuration.Default()
	config.MetricsInterval = 1 * time.Second

	_, _, _ = testutils.DeployJob(5, func() *dataflow.Dataflow {
		return CreateTaxiCSVDataFlow(400)
	}, config)

	log.Println("[CSV] Pipeline running, collecting metrics for 30 seconds...")
	time.Sleep(30 * time.Second)
	log.Println("[CSV] Done collecting metrics")

	err := os.MkdirAll("../saved_metrics_csv", os.ModePerm)
	if err != nil {
		log.Printf("Failed to create saved_metrics_csv dir: %v", err)
	}
	copyFile(
		"./data/metricDB/metricCollector.db",
		"../saved_metrics_csv/metricCollector.db",
	)
	copyFile(
		"./data/metricDB/metricCollector.db-wal",
		"../saved_metrics_csv/metricCollector.db-wal",
	)
	copyFile(
		"./data/metricDB/metricCollector.db-shm",
		"../saved_metrics_csv/metricCollector.db-shm",
	)

	testutils.CleanUpDataFolder()
}
