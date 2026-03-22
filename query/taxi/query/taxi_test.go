package taxi

import (
	"log"
	"os"
	"reflect"
	"testing"
	"time"

	"github.com/CS-551/HoloStream/api/dataflow"
	"github.com/CS-551/HoloStream/api/tuple"
	"github.com/CS-551/HoloStream/internal/configuration"
	testutils "github.com/CS-551/HoloStream/test/testUtils"
)

// [Note] UPDATE THE QUERY ACCORDINGLY IN THIS FILE IF Taxi LOGIC CHANGES

// In this test, we use a fixed input set to test the correctness of taxi, by
// comparing output of the query with expected results

// type TaxiTrip = tuple.Tuple14[
// string,  // V1: medallion
// string,  // V2: hackLicense
// string,  // V3: vendorID
// int64,   // V4: rateCode
// string,  // V5: storeAndFwdFlag
// int64,   // V6: pickupDatetime
// int64,   // V7: dropoffDatetime
// int64,   // V8: passengerCount
// int64,   // V9: tripTimeSecs
// float64, // V10: tripDistance
// float64, // V11: pickupLongitude
// float64, // V12: pickupLatitude
// float64, // V13: dropoffLongitude
// float64, // V14: dropoffLatitude
// ]

func TestTaxiCorrectness(t *testing.T) {
	Results = make([]tuple.Tuple4[
		int64, int64, int64, int64,
	], 0)

	//************************************************************
	// DEPLOYMENT
	//************************************************************
	// Sync channel to signal the end of the test
	done := make(chan struct{})
	log.Println("[E2E] Starting the deployment")
	config := configuration.Default()
	config.MetricsInterval = 1 * time.Second
	numWorkers := 5
	_, workers, _ := testutils.DeployJob(numWorkers, TaxiTest, config)

	// Monitor Sink watermark progress to detect the end of the test
	var sink dataflow.Operator
	for _, w := range workers {
		if w.AssignedTask.IsSink() {
			sink = w.AssignedTask
			break
		}
	}
	expectedWM := int64(1200)
	// Wait till we receive the ending watermark
	go testutils.MonitorEndOfTest(sink, done, expectedWM)

	// Wait for the test to be compeleted
	<-done
	log.Println("[E2E] Test completed")

	// wait for metrics to flush
	time.Sleep(2 * time.Second)

	//************************************************************
	// CHECK CORRECTNESS
	//************************************************************

	// Check number of result
	expectedCount := len(SampleResults)
	if len(Results) != expectedCount {
		t.Errorf(
			"Incorrect amount of results=%d, expect=%d",
			len(Results),
			expectedCount,
		)
	}

	// Check if the set of results is the same, we do this because if a watermark will trigger more
	// than one window, then the arriving sequence of those results is not fixed
	expectedMap := make(map[int64]tuple.Tuple3[int64, int64, int64])
	for _, e := range SampleResults {
		expectedMap[e.V1] = *tuple.NewTuple3(
			e.V2,
			e.V3,
			e.V4,
		)
	}
	actualMap := make(map[int64]tuple.Tuple3[int64, int64, int64])

	for _, actualResult := range Results {
		actualMap[actualResult.V1] = *tuple.NewTuple3(
			actualResult.V2,
			actualResult.V3,
			actualResult.V4,
		)
	}
	if !reflect.DeepEqual(expectedMap, actualMap) {
		t.Errorf(
			"Incorrect result, expected %v, got %v ",
			SampleResults,
			Results,
		)
	}

	//************************************************************
	// CLEANUP
	//************************************************************

	// Save metrics DB before cleanup
	err := os.MkdirAll("../saved_metrics", os.ModePerm)
	if err != nil {
		log.Printf("Failed to create saved_metrics dir: %v", err)
	}
	err = copyFile(
		"./data/metricDB/metricCollector.db",
		"../saved_metrics/metricCollector.db",
	)

	if err != nil {
		log.Printf("Failed to save metrics DB: %v", err)
	}
	err = copyFile(
		"./data/metricDB/metricCollector.db-wal",
		"../saved_metrics/metricCollector.db-wal",
	)

	if err != nil {
		log.Printf("Failed to save metrics DB WAL: %v", err)
	}
	err = copyFile(
		"./data/metricDB/metricCollector.db-shm",
		"../saved_metrics/metricCollector.db-shm",
	)

	if err != nil {
		log.Printf("Failed to save metrics DB SHM: %v", err)
	}

	testutils.CleanUpDataFolder()
}

func TaxiTest() *dataflow.Dataflow {
	return CreateTaxiDataFlow(400)
}

func copyFile(src, dst string) error {
	input, err := os.ReadFile(src)
	if err != nil {
		return err
	}
	return os.WriteFile(dst, input, 0644)
}
