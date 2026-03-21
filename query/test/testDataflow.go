package test

import (
	"time"
	//"math/rand"

	"github.com/CS-551/HoloStream/api/dataflow"
	//"github.com/CS-551/HoloStream/api/tuple"
	ta 	"github.com/CS-551/HoloStream/api/timestampAssigner"
	rateLimiter "github.com/CS-551/HoloStream/query/rateLimiter"
	//source "github.com/CS-551/HoloStream/api/dataflow/source.go"

	models "github.com/CS-551/HoloStream/query/test/models"
	testSource "github.com/CS-551/HoloStream/query/test/sourceFunc"
)

func createTestDataflow(reuseLevel string, eventRate int, maxRecords int) *dataflow.Dataflow  {
	df := dataflow.NewDataflow()
	// rateLimiter setup
	rates := []int{eventRate}	// could do 1000 events/sec to start?
	intervals := []int{}		// constant input rate (no change inteval) if it's possible to define it this way?
	limiter := rateLimiter.NewRateLimiter(rates, intervals)

	// source operator
	sourceOperator := dataflow.NewSource[*models.TestRecord](
		"testSourceOperator", 
		testSource.TestSourceFunc(limiter, reuseLevel, maxRecords),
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

	// add stateful operator
	


	// sink operator
	var numProcessedRecords = 0
	sinkOperator := dataflow.NewSink(
		"testSink",
		func(t *models.TestRecord) {
			numProcessedRecords ++
		},
	)
	sinkOperator.SetParallelism(1)
	dataflow.AddOperator(df, sinkOperator)

	//dataflow.Add1To1Stream(df, sourceOperator, join op)
	//dataflow.Add1To1Stream(df, join op, sinkOperator)

	return df
}

