package dataflow

import (
	"log"
	"sync/atomic"

	"github.com/CS-551/HoloStream/api/collector"
	ka "github.com/CS-551/HoloStream/api/keyAssigner"
	"github.com/CS-551/HoloStream/api/stateClient"
	"github.com/CS-551/HoloStream/api/stateClient/stateType"
	"github.com/CS-551/HoloStream/api/tuple"
	"github.com/CS-551/HoloStream/internal/buffer"
	"github.com/CS-551/HoloStream/internal/supplier"
)

// StatefulMapper2 supports 2 states as compared to StatefulMapper
// This is an example to demonstrate how to implement new operators with
// multiple states.

type StatefulMapper2[IN, OUT tuple.Tuple, K comparable, V1 stateType.StateType, V2 stateType.StateType] struct {
	*StatefulOperatorBase1Upstream[IN, K]

	// StatefulMapper2 has 2 states
	StateID1 uint16
	StateID2 uint16

	// UDF that takes 1 input record and output 1 output record with state api
	F func(IN, V1, V2) OUT

	batchGeneration uint64
}

// Type validation at compile time
var _ OperatorWith1InputStream[tuple.Tuple] = (*StatefulMapper2[tuple.Tuple, tuple.Tuple, any, stateType.StateType, stateType.StateType])(
	nil,
)

var _ OperatorWith1OutputStream[tuple.Tuple] = (*StatefulMapper2[tuple.Tuple, tuple.Tuple, any, stateType.StateType, stateType.StateType])(
	nil,
)

// API exposed to users to define the operator
func NewStatefulMapper2[IN, OUT tuple.Tuple, K comparable, V1 stateType.StateType, V2 stateType.StateType](
	name string,
	keyAssigner *ka.KeyAssigner[IN, K],
	f func(IN, V1, V2) OUT,
) *StatefulMapper2[IN, OUT, K, V1, V2] {

	statefulMapper := &StatefulMapper2[IN, OUT, K, V1, V2]{
		StatefulOperatorBase1Upstream: NewStatefulOperatorBase1Upstream(
			name,
			keyAssigner,
			stateClient.SimpleStateClient,
		),
		F: f,
	}

	// Register state types to StateClient.
	statefulMapper.StateID1 = stateClient.RegisterState[V1](
		statefulMapper.StateClient,
	)
	statefulMapper.StateID2 = stateClient.RegisterState[V2](
		statefulMapper.StateClient,
	)

	// Default supplier is RoundRobinSupplier - 1 upstream operator expected
	statefulMapper.Supplier = supplier.NewRoundRobinSupplier(name, 1)

	// Default collector is RoundRobinCollector
	// It can be reset to KeybyCollector by calling keyby operation
	statefulMapper.Collector = collector.NewRoundRobinCollector[OUT](name)

	return statefulMapper
}

// Implement the interface method ProcessBatch(buffer.WorkUnit)
func (sm *StatefulMapper2[IN, OUT, K, V1, V2]) ProcessBatch(
	workUnit buffer.WorkUnit,
	subSupplierName string,
) {

	batch, ok := workUnit.(*buffer.Batch[IN])
	if !ok {
		log.Fatalln("Input to ProcessBatch() should be Batch[T]")
	}

	// Extract all key fields from the batch
	keys := make([]K, batch.TotalNumRecords)
	for i, record := range batch.Records[0:batch.TotalNumRecords] {
		keys[i] = sm.KeyAssigner.GetKey(record)
	}
	generation := atomic.AddUint64(&sm.batchGeneration, 1)

	// Prefetch the batch state to memory before processing
	if !sm.StateClient.IsCacheDisabled() {
		sm.StateClient.PrepareSimpleStateBatch(keys, []uint16{sm.StateID1, sm.StateID2}, generation)
	}

	var state1 V1
	var state2 V2
	var output OUT

	if sm.StateClient.IsCacheDisabled() {
		for i, record := range batch.Records[0:batch.TotalNumRecords] {

			// Fetch state for current record directly
			state1 = stateClient.FetchDirectSimpleState[V1](sm.StateClient, keys[i], sm.StateID1)
			state2 = stateClient.FetchDirectSimpleState[V2](sm.StateClient, keys[i], sm.StateID2)

			// Execute UDF to process the input record
			output = sm.F(record, state1, state2)

			// Store the timestamp of the input record - this is used to assign
			// timestamp for the output record in Emit()
			sm.Collector.SetCurrentTimestamp(record.GetTimestamp())

			// Call collector to push the output record to the downstream
			sm.Collector.Emit(output)

			// Flush the changed states for the key
			stateClient.FlushDirectSimpleState(sm.StateClient, keys[i], sm.StateID1, state1)
			stateClient.FlushDirectSimpleState(sm.StateClient, keys[i], sm.StateID2, state2)
		}
		return
	}

	for i, record := range batch.Records[0:batch.TotalNumRecords] {

		// Get state for current record
		state1, ok = sm.StateClient.GetSimpleState(sm.StateID1, keys[i]).(V1)
		if !ok {
			log.Fatalln("Fetched state1 failed for type assertion")
		}
		state2, ok = sm.StateClient.GetSimpleState(sm.StateID2, keys[i]).(V2)
		if !ok {
			log.Fatalln("Fetched state2 failed for type assertion")
		}

		// Execute UDF to process the input record
		output = sm.F(record, state1, state2)

		// Store the timestamp of the input record - this is used to assign
		// timestamp for the output record in Emit()
		sm.Collector.SetCurrentTimestamp(record.GetTimestamp())

		// Call collector to push the output record to the downstream
		sm.Collector.Emit(output)
	}

	// Flush local cache to StateService
	sm.StateClient.FlushSimpleState()
}

// Validate input type at compile time
func (sm *StatefulMapper2[IN, OUT, K, V1, V2]) InputTupleType1() IN {
	panic("Uninvokable: this is for compile time check")
}

// Validate output type at compile time
func (sm *StatefulMapper2[IN, OUT, K, V1, V2]) OutputTupleType1() OUT {
	panic("Uninvokable: this is for compile time check")
}

// Prefetch triggers async state fetch for next batch
func (sm *StatefulMapper2[IN, OUT, K, V1, V2]) Prefetch() {
	if sm.StateClient.IsCacheDisabled() || !sm.StateClient.IsCrossBatchEnabled() {
		return
	}
	nextBatch, _ := sm.Supplier.PeekWorkUnit()
	if nextBatch == nil {
		return
	}

	batch, ok := nextBatch.(*buffer.Batch[IN])
	if !ok {
		return
	}

	keys := make([]K, batch.TotalNumRecords)
	for i, record := range batch.Records[0:batch.TotalNumRecords] {
		keys[i] = sm.KeyAssigner.GetKey(record)
	}

	nextGeneration := atomic.LoadUint64(&sm.batchGeneration) + 1
	sm.StateClient.PrefetchSimpleStateBatch(keys, []uint16{sm.StateID1, sm.StateID2}, nextGeneration)
}
