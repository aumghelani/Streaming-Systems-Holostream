package taxi

import (
	"math"
	"time"

	"github.com/CS-551/HoloStream/api/collector"
	"github.com/CS-551/HoloStream/api/dataflow"
	"github.com/CS-551/HoloStream/api/tuple"
	"github.com/CS-551/HoloStream/query/rateLimiter"
	taxiFileSource "github.com/CS-551/HoloStream/query/taxi/fileSourceFunc"
	"github.com/CS-551/HoloStream/query/taxi/models"
)

/******************************************************************************
	              Helper function to calculate cellID
******************************************************************************/
// Return cellID and whether the point is inside the area of interest
func GetCellID(lon, lat float64) (int64, bool) {
	const (
		lat0     = 41.474937 // Center of cell 1.1
		lon0     = -74.913585
		deltaLat = 0.004489 // ≈ 500m
		deltaLon = 0.005986 // ≈ 500m at 41.5°N
		maxIndex = 300
	)

	// Compute indices
	east := int64(math.Floor((lon-lon0)/deltaLon)) + 1
	south := int64(math.Floor((lat0-lat)/deltaLat)) + 1

	// Check bounds,
	if east < 1 || east > maxIndex || south < 1 || south > maxIndex {
		return 0, false // Outlier
	}

	// Combine to single cell_id
	cellID := south*(maxIndex+1) + east
	return cellID, true
}

// FileSource
func TaxiTripFileSource() *dataflow.Source[*models.TaxiTrip] {
	// Output rates per second
	rates := []int{500, 1000}
	// After how many seconds to change to the next rate limit
	intervals := []int{600}

	rateLimiter := rateLimiter.NewRateLimiter(rates, intervals)

	taxiTripSource := dataflow.NewSource[*models.TaxiTrip](
		"taxiSource",
		taxiFileSource.TaxiFileSourceFunc[*models.TaxiTrip](
			rateLimiter,
			0,
			true,
			//./query/taxi/tripData/taxi_trips.csv",
			"../tripData/taxi_trips.csv",
		),
	)

	return taxiTripSource
}

// Do nothing Sink
func DummySink() *dataflow.Sink[*tuple.Tuple4[int64, int64, int64, int64]] {
	sink := dataflow.NewSink(
		"sink",
		func(
			t *tuple.Tuple4[
				int64, int64, int64, int64,
			],
		) {
		},
	)

	return sink
}

// Source for test
func TaxiTripSourceForTest() *dataflow.Source[*models.TaxiTrip] {
	taxiTripSource := dataflow.NewSource[*models.TaxiTrip](
		"source",
		func(co collector.Collector) {
			for _, event := range SampleInput {
				time.Sleep(200 * time.Millisecond)
				co.Emit(&event)
			}
		},
	)
	return taxiTripSource
}

// Sink for test
func SinkForTest() *dataflow.Sink[*tuple.Tuple4[int64, int64, int64, int64]] {
	sink := dataflow.NewSink(
		"sink",
		func(
			t *tuple.Tuple4[
				int64, int64, int64, int64,
			]) {
			Results = append(Results, *t)
		},
	)
	return sink
}
