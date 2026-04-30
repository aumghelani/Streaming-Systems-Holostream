package sourceFunc

import (
	"math/rand"
	"time"

	"github.com/CS-551/HoloStream/api/collector"
	//"github.com/CS-551/HoloStream/api/dataflow"
	//"github.com/CS-551/HoloStream/api/tuple"
	rateLimiter "github.com/CS-551/HoloStream/query/rateLimiter"
	models "github.com/CS-551/HoloStream/query/test/models"
)

func TestSourceFunc(
	rateLimiter *rateLimiter.RateLimiter,
	reuseLevel string, // defining two modes for running experiments: high vs low reuseLevel
	batchOverlap string, // "full", "partial", "sliding", or "none"
	cacheCapacity int,
	maxRecords int,
) func(collector.Collector) {
	return func(co collector.Collector) {
		var uniqueKeyNum int64 = 0
		var recordsEmitted = 0
		batchIndex := 0
		// Keep the working key set smaller than cache capacity so overlap has a
		// measurable effect in experiments.
		var uniqueKeysPerBatch int
		if cacheCapacity > 0 {
			uniqueKeysPerBatch = int(float64(cacheCapacity) * 0.7)
		} else {
			uniqueKeysPerBatch = 100
		}
		for recordsEmitted < maxRecords {
			startTime := time.Now()
			eventRate := rateLimiter.GetRateLimit()
			var baseKey int64
			if reuseLevel == "high" {
				shiftAmount := batchShiftAmount(batchOverlap, uniqueKeysPerBatch)
				baseKey = int64(batchIndex * shiftAmount)
			}

			currentEvent := 0
			for currentEvent < eventRate && recordsEmitted < maxRecords {
				var key int64
				if reuseLevel == "high" {
					key = baseKey + int64(rand.Intn(uniqueKeysPerBatch))
				} else {
					key = uniqueKeyNum
					uniqueKeyNum++
				}
				record := &models.TestRecord{
					V1: key,
					V2: int64(rand.Intn(10) + 30),
					V3: time.Now().UnixMilli(),
				}
				co.Emit(record)
				currentEvent++
				recordsEmitted++
			}
			batchIndex++
			timeElapsed := time.Since(startTime)
			if timeElapsed < time.Second {
				time.Sleep(time.Second - timeElapsed)
			}
			rateLimiter.Interval++
		}
	}
}

func TestSourceFuncBatchOverlap(
	rateLimiter *rateLimiter.RateLimiter,
	reuseLevel string,
	batchOverlap string,
	cacheCapacity int,
	maxRecords int,
) func(collector.Collector) {
	return TestSourceFunc(rateLimiter, reuseLevel, batchOverlap, cacheCapacity, maxRecords)
}

func batchShiftAmount(batchOverlap string, uniqueKeysPerBatch int) int {
	switch batchOverlap {
	case "full":
		return 0
	case "partial":
		return maxInt(1, uniqueKeysPerBatch/2)
	case "sliding":
		return 1
	case "none":
		return uniqueKeysPerBatch
	default:
		return 0
	}
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}

// copied AssignTimestampAndWatermark from source api
/*
// Assign timestamp and watermark generation related parameters
// We only have periodic watermark generator for now
func (source *Source[OUT]) AssignTimestampAndWatermark(
	tsAssigner *ta.TimestampAssigner[OUT],
	watermarkInterval time.Duration,
	maxAllowedDelay time.Duration,
) {

	if tsAssigner == nil {
		log.Fatalf("TimestampAssigner is nil")
	}

	periodicGenerator := watermark.NewPeriodicWatermarkGenerator(
		watermarkInterval,
		maxAllowedDelay,
	)

	source.Collector.SetTsAssignerAndWatermarkGenerator(
		tsAssigner,
		periodicGenerator,
	)
}


func TestSource(
	numRecords int,
	numUniqueKeys int64,
	delay time.Duration,
) *dataflow.Source[*tuple.Tuple2[int64, int64]]{

	return dataflow.NewSource[*tuple.Tuple2[int64, int64]] (
	"testSource",
	func(co collector.Collector) {

		for i := 0; i<numRecords; i++ {
			key := int64(i)%numUniqueKeys
			if delay > 0 {
				time.Sleep (delay)
			}
			t := tuple.NewTuple2(key, int64(1))
			co.Emit(t)
		}
		// emit a watermark

	},
)
}
*/
