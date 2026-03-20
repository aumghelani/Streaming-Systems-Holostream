package test

import (
	"time"
	"math/rand"

	"github.com/CS-551/HoloStream/api/collector"
	"github.com/CS-551/HoloStream/api/dataflow"
	"github.com/CS-551/HoloStream/api/tuple"
	ta 	"github.com/CS-551/HoloStream/api/timestampAssigner"
	rateLimiter "github.com/CS-551/HoloStream/query/rateLimiter"
	source "github.com/CS-551/HoloStream/api/dataflow/source.go"

	models "github.com/CS-551/HoloStream-Team-5/query/test/models"
	"github.com/CS-551/HoloStream-Team-5/query/test/sourceFunc/testSource"
)

func createTestDataflow(reuseLevel string, eventRate int) *dataflow.Dataflow  {
	df := dataflow.NewDataflow()
	// rateLimiter setup
	rates := []int{eventRate}	// could do 1000 events/sec to start?
	intervals := []int{}		// constant input rate (no change inteval) if it's possible to define it this way?
	limiter := rateLimiter.NewRateLimiter(rates, intervals)

	// source operator
	sourceOperator := dataflow.NewSource[*models.TestRecord](
		"testSourceOperator", 
		testSource.TestSourceFunc(limiter, reuseLevel),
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

	// add join operator 

	// sink operator
	sinkOperator := dataflow.NewSink(
		"testSink",
		func(t *models.TestRecord) {
		},
	)
	sinkOperator.SetParallelism(1)
	dataflow.AddOperator(df, sinkOperator)

	//dataflow.Add1To1Stream(df, sourceOperator, join op)
	//dataflow.Add1To1Stream(df, join op, sinkOperator)

	return df
}