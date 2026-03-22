// benchmark_operators.go defines UDF functions and query builders for benchmark workloads.
package benchmarks

import (
	"fmt"
	"log"
	"math/rand"

	"github.com/CS-551/HoloStream/api/collector"
	"github.com/CS-551/HoloStream/api/dataflow"
	ka "github.com/CS-551/HoloStream/api/keyAssigner"
	"github.com/CS-551/HoloStream/api/stateClient/stateType"
	"github.com/CS-551/HoloStream/api/tuple"
)

// LowComputeUDF mirrors the Counter example: read count, increment, write back.
// Signature matches StatefulMapper's F func(IN, V) OUT.
func LowComputeUDF(
	in *tuple.Tuple2[string, float64],
	state *stateType.ValueState[*tuple.Tuple1[int]],
) *tuple.Tuple2[string, int] {

	curCount, exist := state.Get()
	if !exist {
		curCount = tuple.NewTuple1(0)
	}

	curCount.V1++
	state.Set(curCount)

	return &tuple.Tuple2[string, int]{
		V1: in.V1,
		V2: curCount.V1,
	}
}

// HighComputeUDF adds a CPU-bound loop on top of the state operation
// to simulate expensive per-record computation.
func HighComputeUDF(
	in *tuple.Tuple2[string, float64],
	state *stateType.ValueState[*tuple.Tuple1[int]],
) *tuple.Tuple2[string, int] {

	curVal, exist := state.Get()
	if !exist {
		curVal = tuple.NewTuple1(0)
	}

	// CPU-bound work: 50k iterations of multiply-and-accumulate
	total := 0
	for i := 0; i < 50000; i++ {
		total += i * i
	}

	curVal.V1 += total
	state.Set(curVal)

	return &tuple.Tuple2[string, int]{
		V1: in.V1,
		V2: curVal.V1,
	}
}

// BuildBenchmarkQuery wires a source -> statefulMapper -> sink pipeline using
// the selected compute mode ("low" or "high").
//
// NOTE: To actually deploy this query, user/user.go must call this function
// from DefaultDataflow(). This file does NOT modify user/user.go — the caller
// must wire it manually.
func BuildBenchmarkQuery(computeMode string) *dataflow.Dataflow {

	df := dataflow.NewDataflow()

	// Source emits records with string keys and float64 values
	source := dataflow.NewSource[*tuple.Tuple2[string, float64]](
		"source",
		func(co collector.Collector) {
			config := DefaultWorkloadConfig()
			config.ComputeMode = computeMode
			rng := rand.New(rand.NewSource(42))
			for {
				batch := GenerateBatch(config, rng)
				for _, record := range batch {
					co.Emit(record)
				}
			}
		},
	)
	source.SetParallelism(1)
	dataflow.AddOperator(df, source)

	// Key assigner extracts V1 (the string key)
	keyAssigner := ka.NewKeyAssigner(
		func(t *tuple.Tuple2[string, float64]) string {
			return t.V1
		},
	)

	// Select UDF based on compute mode
	var udf func(*tuple.Tuple2[string, float64], *stateType.ValueState[*tuple.Tuple1[int]]) *tuple.Tuple2[string, int]
	switch computeMode {
	case "low":
		udf = LowComputeUDF
	case "high":
		udf = HighComputeUDF
	default:
		log.Fatalf("unknown compute mode: %s (expected \"low\" or \"high\")", computeMode)
	}

	statefulMapper := dataflow.NewStatefulMapper(
		"statefulMapper",
		keyAssigner,
		udf,
	)
	statefulMapper.SetParallelism(2)
	dataflow.AddOperator(df, statefulMapper)

	// Sink discards output
	sink := dataflow.NewSink("sink", func(in *tuple.Tuple2[string, int]) {
		_ = fmt.Sprintf("%s:%d", in.V1, in.V2) // prevent dead-code elimination
	})
	sink.SetParallelism(1)
	dataflow.AddOperator(df, sink)

	// Wire: source -> statefulMapper -> sink
	dataflow.Add1To1Stream(df, source, statefulMapper)
	dataflow.Add1To1Stream(df, statefulMapper, sink)

	return df
}
