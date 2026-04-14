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

type StatefulFlatmap[IN, OUT tuple.Tuple, K comparable, V stateType.StateType] struct {
	*StatefulOperatorBase1Upstream[IN, K]

	// StatefulFlatmap only has 1 state
	StateID uint16

	// UDF that takes 1 input record and allows user to
	// output 0 or more output records through the collector
	F func(IN, V, collector.Collector)

	batchGeneration uint64
}

// Type validation at compile time
var _ OperatorWith1InputStream[tuple.Tuple] = (*StatefulFlatmap[tuple.Tuple, tuple.Tuple, any, stateType.StateType])(
	nil,
)

var _ OperatorWith1OutputStream[tuple.Tuple] = (*StatefulFlatmap[tuple.Tuple, tuple.Tuple, any, stateType.StateType])(
	nil,
)

// API exposed to users
func NewStatefulFlatmap[IN, OUT tuple.Tuple, K comparable, V stateType.StateType](
	name string,
	keyAssigner *ka.KeyAssigner[IN, K],
	f func(IN, V, collector.Collector),
) *StatefulFlatmap[IN, OUT, K, V] {

	statefulFlatmap := &StatefulFlatmap[IN, OUT, K, V]{
		StatefulOperatorBase1Upstream: NewStatefulOperatorBase1Upstream(
			name,
			keyAssigner,
			stateClient.SimpleStateClient,
		),
		F: f,
	}

	// Register state type to StateClient.
	statefulFlatmap.StateID = stateClient.RegisterState[V](
		statefulFlatmap.StateClient,
	)

	// Default supplier is RoundRobinSupplier - 1 upstream operator expected
	statefulFlatmap.Supplier = supplier.NewRoundRobinSupplier(name, 1)

	// Default collector is RoundRobinCollector
	// It can be reset to KeybyCollector by calling keyby operation
	statefulFlatmap.Collector = collector.NewRoundRobinCollector[OUT](name)

	return statefulFlatmap
}

// Implement the interface method ProcessBatch(buffer.WorkUnit)
func (sfm *StatefulFlatmap[IN, OUT, K, V]) ProcessBatch(
	workUnit buffer.WorkUnit,
	subSupplierName string,
) {
	sc := sfm.StateClient
	batch, ok := workUnit.(*buffer.Batch[IN])
	if !ok {
		log.Fatalln("Input to ProcessBatch() should be Batch[T]")
	}

	// Extract all key fields from the batch
	keys := make([]K, batch.TotalNumRecords)
	for i, record := range batch.Records[0:batch.TotalNumRecords] {
		keys[i] = sfm.KeyAssigner.GetKey(record)
	}
	generation := atomic.AddUint64(&sfm.batchGeneration, 1)

	// Prefetch the batch state to memory before processing
	if !sc.IsCacheDisabled() {
		sfm.StateClient.PrepareSimpleStateBatch(keys, []uint16{sfm.StateID}, generation)
	}

	var curState V
	for i, record := range batch.Records[0:batch.TotalNumRecords] {

		if !sc.IsCacheDisabled() {
			// Get state for current record
			curState, ok = sfm.StateClient.GetSimpleState(sfm.StateID, keys[i]).(V)
			if !ok {
				log.Fatalln("Fetched state failed for type assertion")
			}

			// Store the timestamp of the input record - this is used to assign
			// timestamp for the output record in Emit()
			sfm.Collector.SetCurrentTimestamp(record.GetTimestamp())

			// Execute UDF to process the input record
			sfm.F(record, curState, sfm.Collector)
		} else {
			// Fetch the state directly from backend
			curState = stateClient.FetchDirectSimpleState[V](sc, keys[i], sfm.StateID)

			// Store the timestamp of the input record - this is used to assign
			// timestamp for the output record in Emit()
			sfm.Collector.SetCurrentTimestamp(record.GetTimestamp())

			// Execute UDF to process the input record
			sfm.F(record, curState, sfm.Collector)

			stateClient.FlushDirectSimpleState(sc, keys[i], sfm.StateID, curState)
		}
	}

	// Flush local cache to state store
	if !sc.IsCacheDisabled() {
		sfm.StateClient.FlushSimpleState()
	}
}

// Validate input type at compile time
func (sfm *StatefulFlatmap[IN, OUT, K, V]) InputTupleType1() IN {
	panic("Uninvokable: this is for compile time check")
}

// Validate output type at compile time
func (sfm *StatefulFlatmap[IN, OUT, K, V]) OutputTupleType1() OUT {
	panic("Uninvokable: this is for compile time check")
}

// Prefetch triggers async state fetch for next batch
func (sfm *StatefulFlatmap[IN, OUT, K, V]) Prefetch() {
	if sfm.StateClient.IsCacheDisabled() || !sfm.StateClient.IsCrossBatchEnabled() {
		return
	}
	nextBatch, _ := sfm.Supplier.PeekWorkUnit()
	if nextBatch == nil {
		return
	}

	batch, ok := nextBatch.(*buffer.Batch[IN])
	if !ok {
		return
	}

	keys := make([]K, batch.TotalNumRecords)
	for i, record := range batch.Records[0:batch.TotalNumRecords] {
		keys[i] = sfm.KeyAssigner.GetKey(record)
	}

	nextGeneration := atomic.LoadUint64(&sfm.batchGeneration) + 1
	sfm.StateClient.PrefetchSimpleStateBatch(keys, []uint16{sfm.StateID}, nextGeneration)
}
