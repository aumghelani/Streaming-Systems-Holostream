package user

import (
	"log"
	"os"
	"strconv"

	"github.com/CS-551/HoloStream/api/dataflow"
	//"github.com/CS-551/HoloStream/query/examples"
	"github.com/CS-551/HoloStream/query/test"
)

/******************************************************************************
				 This is the user space to define the dataflow
******************************************************************************/

// Default dataflow
func DefaultDataflow() *dataflow.Dataflow {
	reuseLevel := getEnvOrDefault("HS_REUSE_LEVEL", "high")
	eventRate := getEnvIntOrDefault("HS_EVENT_RATE", 1000)
	maxRecords := getEnvIntOrDefault("HS_MAX_RECORDS", 30000)
	mode := getEnvOrDefault("HS_MODE", "readwrite")
	batchOverlap := getEnvOrDefault("HS_BATCH_OVERLAP", "full")
	cacheCapacity := getEnvIntOrDefault("HS_CACHE_CAPACITY", 1000)

	log.Printf(
		"[Job INFO] run default dataflow reuse=%s rate=%d maxRecords=%d mode=%s overlap=%s cacheCapacity=%d",
		reuseLevel,
		eventRate,
		maxRecords,
		mode,
		batchOverlap,
		cacheCapacity,
	)
	//return examples.Example_Count_Query()
	return test.CreateTestDataflow(
		reuseLevel,
		eventRate,
		maxRecords,
		mode,
		batchOverlap,
		cacheCapacity,
	)
}

func getEnvOrDefault(key string, defaultValue string) string {
	value := os.Getenv(key)
	if value == "" {
		return defaultValue
	}

	return value
}

func getEnvIntOrDefault(key string, defaultValue int) int {
	value := os.Getenv(key)
	if value == "" {
		return defaultValue
	}

	parsed, err := strconv.Atoi(value)
	if err != nil {
		log.Printf(
			"[Job WARN] invalid integer env %s=%q, falling back to %d",
			key,
			value,
			defaultValue,
		)
		return defaultValue
	}

	return parsed
}
