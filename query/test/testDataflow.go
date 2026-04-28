package test

import (
	"time"
	//"math/rand"

	"log"

	"github.com/CS-551/HoloStream/api/dataflow"
	"github.com/CS-551/HoloStream/api/stateClient/stateType"

	//"github.com/CS-551/HoloStream/api/tuple"
	ta "github.com/CS-551/HoloStream/api/timestampAssigner"
	"github.com/CS-551/HoloStream/api/tuple"
	rateLimiter "github.com/CS-551/HoloStream/query/rateLimiter"

	//source "github.com/CS-551/HoloStream/api/dataflow/source.go"

	ka "github.com/CS-551/HoloStream/api/keyAssigner"
	models "github.com/CS-551/HoloStream/query/test/models"
	testSource "github.com/CS-551/HoloStream/query/test/sourceFunc"
)

func CreateTestDataflow(reuseLevel string, eventRate int, maxRecords int, mode string, batchOverlap string, cacheCapacity int ) *dataflow.Dataflow {
	df := dataflow.NewDataflow()

	// rateLimiter setup
	rates := []int{eventRate}  // could do 1000 events/sec to start?
	intervals := []int{999999} // constant input rate (no change inteval) if it's possible to define it this way?
	limiter := rateLimiter.NewRateLimiter(rates, intervals)

	// source operator
	sourceOperator := dataflow.NewSource[*models.TestRecord](
		"testSourceOperator",
		testSource.TestSourceFunc(limiter, reuseLevel, batchOverlap, cacheCapacity, maxRecords),
	)
	// assign timestamp
	tsAssigner := ta.NewTimestampAssigner(
		func(rec *models.TestRecord) int64 {
			return rec.V3 // using built-in timestamp from record struct to assign
		},
	)
	sourceOperator.AssignTimestampAndWatermark(tsAssigner, 200*time.Millisecond, 0*time.Second)
	sourceOperator.SetParallelism(1)
	dataflow.AddOperator(df, sourceOperator)

	// add stateful operator: currently using statefulMap.go
	keyGetter := func(rec *models.TestRecord) int {
		return int(rec.V1)
	}
	keyAssigner := ka.NewKeyAssigner(keyGetter)

	// sink operator
	var numProcessedRecords = 0
	sinkOperator := dataflow.NewSink(
		"testSink",
		func(t *models.TestRecord) {
			numProcessedRecords++
		},
	)
	sinkOperator.SetParallelism(1)
	dataflow.AddOperator(df, sinkOperator)
	switch mode {
	case "readwrite":
		mapperFunc := func(record *models.TestRecord, state *stateType.ValueState[*tuple.Tuple1[int]]) *models.TestRecord {
			tup, ok := state.Get()
			var stateVal int
			if ok && tup != nil {
				stateVal = tup.V1
			}
			record.V2 = record.V2 + int64(stateVal)
			state.Set(tuple.NewTuple1(int(record.V2)))
			return record
		}
		mapperOperator := dataflow.NewStatefulMapper[*models.TestRecord, *models.TestRecord, int, *stateType.ValueState[*tuple.Tuple1[int]]](
			"testStatefulMapper", keyAssigner, mapperFunc,
		)
		mapperOperator.SetParallelism(1)
		dataflow.AddOperator(df, mapperOperator)
		dataflow.Add1To1Stream(df, sourceOperator, mapperOperator)
		dataflow.Add1To1Stream(df, mapperOperator, sinkOperator)

	case "appendonly":
		mapperFunc := func(record *models.TestRecord, state *stateType.ListState[*tuple.Tuple1[int64]]) *models.TestRecord {
			state.Add(tuple.NewTuple1(record.V2))
			return record
		}
		mapperOperator := dataflow.NewStatefulMapper[*models.TestRecord, *models.TestRecord, int, *stateType.ListState[*tuple.Tuple1[int64]]](
			"testStatefulMapper", keyAssigner, mapperFunc,
		)
		mapperOperator.WriteOnly = false
		mapperOperator.SetParallelism(1)
		dataflow.AddOperator(df, mapperOperator)
		dataflow.Add1To1Stream(df, sourceOperator, mapperOperator)
		dataflow.Add1To1Stream(df, mapperOperator, sinkOperator)

	case "writeonly":
		mapperFunc := func(record *models.TestRecord, state *stateType.ValueState[*tuple.Tuple1[int64]]) *models.TestRecord {
			state.Set(tuple.NewTuple1(record.V2))
			return record
		}
		mapperOperator := dataflow.NewStatefulMapper[*models.TestRecord, *models.TestRecord, int, *stateType.ValueState[*tuple.Tuple1[int64]]](
			"testStatefulMapper", keyAssigner, mapperFunc,
		)
		mapperOperator.WriteOnly = true
		mapperOperator.SetParallelism(1)
		dataflow.AddOperator(df, mapperOperator)
		dataflow.Add1To1Stream(df, sourceOperator, mapperOperator)
		dataflow.Add1To1Stream(df, mapperOperator, sinkOperator)
	case "appendwriteonly":
		mapperFunc := func(record *models.TestRecord, state *stateType.ListState[*tuple.Tuple1[int64]]) *models.TestRecord {
			state.Add(tuple.NewTuple1(record.V2))
			return record
		}
		mapperOperator := dataflow.NewStatefulMapper[*models.TestRecord, *models.TestRecord, int, *stateType.ListState[*tuple.Tuple1[int64]]](
			"testStatefulMapper", keyAssigner, mapperFunc,
		)
		mapperOperator.WriteOnly = true
		mapperOperator.SetParallelism(1)
		dataflow.AddOperator(df, mapperOperator)
		dataflow.Add1To1Stream(df, sourceOperator, mapperOperator)
		dataflow.Add1To1Stream(df, mapperOperator, sinkOperator)
	default:
		log.Fatalf("Unknown mode: %s. Use 'readwrite', 'appendonly', or 'writeonly'", mode)
	}

	return df
}



//// ADDING ADDITIONAL/ALTENRATIVE TEST DATAFLOW THAT CAN SPECIFY BATCH OVERLAP
func CreateTestDataflowBatchOverlap(reuseLevel string, eventRate int, maxRecords int, mode string, batchOverlap string, cacheCapacity int ) *dataflow.Dataflow {
	df := dataflow.NewDataflow()

	// rateLimiter setup
	rates := []int{eventRate}  // could do 1000 events/sec to start?
	intervals := []int{999999} // constant input rate (no change inteval) if it's possible to define it this way?
	limiter := rateLimiter.NewRateLimiter(rates, intervals)

	// source operator
	sourceOperator := dataflow.NewSource[*models.TestRecord](
		"testSourceOperatorBatchOverlap",
		testSource.TestSourceFuncBatchOverlap(limiter, reuseLevel, batchOverlap, cacheCapacity, maxRecords),
	)
	// assign timestamp
	tsAssigner := ta.NewTimestampAssigner(
		func(rec *models.TestRecord) int64 {
			return rec.V3 // using built-in timestamp from record struct to assign
		},
	)
	sourceOperator.AssignTimestampAndWatermark(tsAssigner, 200*time.Millisecond, 0*time.Second)
	sourceOperator.SetParallelism(1)
	dataflow.AddOperator(df, sourceOperator)

	// add stateful operator: currently using statefulMap.go
	keyGetter := func(rec *models.TestRecord) int {
		return int(rec.V1)
	}
	keyAssigner := ka.NewKeyAssigner(keyGetter)

	// sink operator
	var numProcessedRecords = 0
	sinkOperator := dataflow.NewSink(
		"testSink",
		func(t *models.TestRecord) {
			numProcessedRecords++
		},
	)
	sinkOperator.SetParallelism(1)
	dataflow.AddOperator(df, sinkOperator)
	switch mode {
	case "readwrite":
		mapperFunc := func(record *models.TestRecord, state *stateType.ValueState[*tuple.Tuple1[int]]) *models.TestRecord {
			tup, ok := state.Get()
			var stateVal int
			if ok && tup != nil {
				stateVal = tup.V1
			}
			record.V2 = record.V2 + int64(stateVal)
			state.Set(tuple.NewTuple1(int(record.V2)))
			return record
		}
		mapperOperator := dataflow.NewStatefulMapper[*models.TestRecord, *models.TestRecord, int, *stateType.ValueState[*tuple.Tuple1[int]]](
			"testStatefulMapper", keyAssigner, mapperFunc,
		)
		mapperOperator.SetParallelism(1)
		dataflow.AddOperator(df, mapperOperator)
		dataflow.Add1To1Stream(df, sourceOperator, mapperOperator)
		dataflow.Add1To1Stream(df, mapperOperator, sinkOperator)

	case "appendonly":
		mapperFunc := func(record *models.TestRecord, state *stateType.ListState[*tuple.Tuple1[int64]]) *models.TestRecord {
			state.Add(tuple.NewTuple1(record.V2))
			return record
		}
		mapperOperator := dataflow.NewStatefulMapper[*models.TestRecord, *models.TestRecord, int, *stateType.ListState[*tuple.Tuple1[int64]]](
			"testStatefulMapper", keyAssigner, mapperFunc,
		)
		mapperOperator.WriteOnly = false
		mapperOperator.SetParallelism(1)
		dataflow.AddOperator(df, mapperOperator)
		dataflow.Add1To1Stream(df, sourceOperator, mapperOperator)
		dataflow.Add1To1Stream(df, mapperOperator, sinkOperator)

	case "writeonly":
		mapperFunc := func(record *models.TestRecord, state *stateType.ValueState[*tuple.Tuple1[int64]]) *models.TestRecord {
			state.Set(tuple.NewTuple1(record.V2))
			return record
		}
		mapperOperator := dataflow.NewStatefulMapper[*models.TestRecord, *models.TestRecord, int, *stateType.ValueState[*tuple.Tuple1[int64]]](
			"testStatefulMapper", keyAssigner, mapperFunc,
		)
		mapperOperator.WriteOnly = true
		mapperOperator.SetParallelism(1)
		dataflow.AddOperator(df, mapperOperator)
		dataflow.Add1To1Stream(df, sourceOperator, mapperOperator)
		dataflow.Add1To1Stream(df, mapperOperator, sinkOperator)
	case "appendwriteonly":
		mapperFunc := func(record *models.TestRecord, state *stateType.ListState[*tuple.Tuple1[int64]]) *models.TestRecord {
			state.Add(tuple.NewTuple1(record.V2))
			return record
		}
		mapperOperator := dataflow.NewStatefulMapper[*models.TestRecord, *models.TestRecord, int, *stateType.ListState[*tuple.Tuple1[int64]]](
			"testStatefulMapper", keyAssigner, mapperFunc,
		)
		mapperOperator.WriteOnly = true
		mapperOperator.SetParallelism(1)
		dataflow.AddOperator(df, mapperOperator)
		dataflow.Add1To1Stream(df, sourceOperator, mapperOperator)
		dataflow.Add1To1Stream(df, mapperOperator, sinkOperator)
	
	}

	return df
}
