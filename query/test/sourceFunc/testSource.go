package sourceFunc

import (
	"time"
	"math/rand"

	"github.com/CS-551/HoloStream/api/collector"
	//"github.com/CS-551/HoloStream/api/dataflow"
	//"github.com/CS-551/HoloStream/api/tuple"
	models "github.com/CS-551/HoloStream/query/test/models"
	rateLimiter "github.com/CS-551/HoloStream/query/rateLimiter"
)



func TestSourceFunc(
	rateLimiter *rateLimiter.RateLimiter,
	reuseLevel string, // defining two modes for runnign experiments: high vs low reuseLevel
	maxRecords int,
)	func(collector.Collector) {
	return func(co collector.Collector) {
		var uniqueKeyNum int64 = 0
		var recordsEmitted = 0 
		for recordsEmitted < maxRecords {
			startTime := time.Now()	// get start time
			eventRate := rateLimiter.GetRateLimit() // rate limit set in dataflow
			currentEvent:= 0
			for currentEvent < eventRate && recordsEmitted < maxRecords {
				var key int64
				if reuseLevel == "high"{
					key = int64(rand.Intn(20)) // pre-specify number of unique keys for high reuse setting
				} else {
					key = uniqueKeyNum
					uniqueKeyNum ++		// new key every time; just incrementing the key number each time
				}
				// generate new record (just a tuple3 as defined in models.go)
				record := &models.TestRecord{
					V1: key,
					V2: int64(rand.Intn(10) + 30), // random number 31-40; just a filler value
					V3: time.Now().UnixMilli(), 	// timestamp
				}
				co.Emit(record)
				currentEvent++
				recordsEmitted++
			}
			// to enforce rate limiter (defined in events/sec), sleep for the rest of the second after # events emitted
			timeElapsed := time.Since(startTime)
			if timeElapsed < time.Second {
				time.Sleep(time.Second - timeElapsed)
			}
			rateLimiter.Interval++
		}
	}
}

////// ADDING ADDITIONAL/ALTERNATIVE TESTSOURCE THAT SUPPORTS SPECIFYING BATCH OVERLAP
func TestSourceFuncBatchOverlap(
	rateLimiter *rateLimiter.RateLimiter,
	reuseLevel string, // defining two modes for runnign experiments: high vs low reuseLevel
	batchOverlap string, // "full", "partial", "none"; partial overlap is like 50$ overlap
	cacheCapacity int,
	maxRecords int,
)	func(collector.Collector) {
	return func(co collector.Collector) {
		var uniqueKeyNum int64 = 0
		var recordsEmitted = 0 
		var batchIndex int = 0
		// set the number of unique keys in the batch; making it less than cache capacity so it doesn't hurt throughput across the board
		var uniqueKeysPerBatch int
		if cacheCapacity > 0 {
			uniqueKeysPerBatch = int(float64(cacheCapacity) * 0.7)   // unique keys per batch take 70% of cache capacity
		} else {
			uniqueKeysPerBatch = 100  // arbitrary filler
		}
		for recordsEmitted < maxRecords {
			startTime := time.Now()	// get start time
			eventRate := rateLimiter.GetRateLimit() // rate limit set in dataflow
			//// adding key batch overlap option for 'high reuse' case (bc low reuse case has zero overlap bc there's no reuse even across batches)
			var baseKey int64 = 0  // base for sliding start of key range
			if reuseLevel == "high" {
				shiftAmount := 0
				if batchOverlap == "none" {  // totally unique keys between batches; no overlapping keys
					shiftAmount = uniqueKeysPerBatch
				} else if batchOverlap == "partial" {
					shiftAmount = uniqueKeysPerBatch/2
				} // else: "full" overlap, ie the same set of unique keys is reused across batches
				baseKey = int64(batchIndex * shiftAmount)
			}
 
			currentEvent:= 0
			for currentEvent < eventRate && recordsEmitted < maxRecords {
				var key int64
				if reuseLevel == "high"{
					key = baseKey + int64(rand.Intn(uniqueKeysPerBatch)) // pre-specify number of unique keys for high reuse setting
				} else {
					key = uniqueKeyNum
					uniqueKeyNum ++		// new key every time; just incrementing the key number each time
				}
				// generate new record (just a tuple3 as defined in models.go)
				record := &models.TestRecord{
					V1: key,
					V2: int64(rand.Intn(10) + 30), // random number 31-40; just a filler value
					V3: time.Now().UnixMilli(), 	// timestamp
				}
				co.Emit(record)
				currentEvent++
				recordsEmitted++
			}
			// to enforce rate limiter (defined in events/sec), sleep for the rest of the second after # events emitted
			timeElapsed := time.Since(startTime)
			if timeElapsed < time.Second {
				time.Sleep(time.Second - timeElapsed)
			}
			rateLimiter.Interval++
		}
	}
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