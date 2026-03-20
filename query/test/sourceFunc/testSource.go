package sourceFunc

import (
	"time"
	"math/rand"

	"github.com/CS-551/HoloStream/api/collector"
	"github.com/CS-551/HoloStream/api/dataflow"
	"github.com/CS-551/HoloStream/api/tuple"
	testRecord "github.com/CS-551/HoloStream-Team-5/tree/cache-disabling/query/test/models"
	rateLimiter "github.com/CS-551/HoloStream/query/rateLimiter"
)



func TestSourceFunc(
	rateLimiter *rateLimiter.RateLimiter,
	reuseLevel string, // defining two modes for runnign experiments: high vs low reuseLevel
)	func(collector.Collector) {
	return func(co collector.Collector) {
		var uniqueKeyNum int64 = 0
		for {
			startTime := time.Now()	// get start time
			eventRate := rateLimiter.GetRateLimit() // rate limit set in dataflow
			currentEvent:= 0
			for currentEvent < eventRate {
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
			}
			// to enforce rate limiter (defined in events/sec), sleep for the rest of the second after # events emitted
			timeElapsed := time.Now().sub(startTime)
			if timeElapsed < time.Second {
				time.Sleep(time.Second - timeElapsed)
			}
			rateLimiter.Interval++
		}
	}
}

/*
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