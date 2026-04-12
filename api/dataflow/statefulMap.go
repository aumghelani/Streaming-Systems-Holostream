package dataflow

import (
	"log"
	"sync/atomic"
	"time"

	"github.com/CS-551/HoloStream/api/collector"
	ka "github.com/CS-551/HoloStream/api/keyAssigner"
	"github.com/CS-551/HoloStream/api/stateClient"
	"github.com/CS-551/HoloStream/api/stateClient/stateType"
	"github.com/CS-551/HoloStream/api/tuple"
	"github.com/CS-551/HoloStream/internal/buffer"
	"github.com/CS-551/HoloStream/internal/supplier"
)

type StatefulMapper[IN, OUT tuple.Tuple, K comparable, V stateType.StateType] struct {
	*StatefulOperatorBase1Upstream[IN, K]

	// StatefulMapper only has 1 state
	StateID uint16

	// UDF that takes 1 input record and output 1 output record with state api
	F func(IN, V) OUT

	// When true, skip state fetch in cache disabled branch
	WriteOnly bool

	batchGeneration uint64
}

// Type validation at compile time
var _ OperatorWith1InputStream[tuple.Tuple] = (*StatefulMapper[tuple.Tuple, tuple.Tuple, any, stateType.StateType])(
	nil,
)

var _ OperatorWith1OutputStream[tuple.Tuple] = (*StatefulMapper[tuple.Tuple, tuple.Tuple, any, stateType.StateType])(
	nil,
)

// API exposed to users
func NewStatefulMapper[IN, OUT tuple.Tuple, K comparable, V stateType.StateType](
	name string,
	keyAssigner *ka.KeyAssigner[IN, K],
	f func(IN, V) OUT,
) *StatefulMapper[IN, OUT, K, V] {

	statefulMapper := &StatefulMapper[IN, OUT, K, V]{
		StatefulOperatorBase1Upstream: NewStatefulOperatorBase1Upstream(
			name,
			keyAssigner,
			stateClient.SimpleStateClient,
		),
		F: f,
	}

	// Register state type to StateClient.
	statefulMapper.StateID = stateClient.RegisterState[V](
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
func (sm *StatefulMapper[IN, OUT, K, V]) ProcessBatch(
	workUnit buffer.WorkUnit,
	subSupplierName string,
) {

	sc := sm.StateClient
	batch, ok := workUnit.(*buffer.Batch[IN])
	if !ok {
		log.Fatalln("Input to ProcessBatch() should be Batch[T]")
	}
	batchStart := time.Now()
	var fetchDur, processDur, flushDur time.Duration
	generation := atomic.AddUint64(&sm.batchGeneration, 1)

	// Extract all key fields from the batch
	keys := make([]K, batch.TotalNumRecords)
	for i, record := range batch.Records[0:batch.TotalNumRecords] {
		keys[i] = sm.KeyAssigner.GetKey(record)
	}

	// Prefetch the batch state to memory before processing
	if !sc.IsCacheDisabled() {
		fetchStart := time.Now()
		sm.StateClient.PrepareSimpleStateBatch(keys, []uint16{sm.StateID}, generation)
		fetchDur += time.Since(fetchStart)
	}

	var curState V
	var output OUT
	for i, record := range batch.Records[0:batch.TotalNumRecords] {

		if !sc.IsCacheDisabled() {
			processStart := time.Now()
			// Get state for current record
			curState, ok = sm.StateClient.GetSimpleState(sm.StateID, keys[i]).(V)
			if !ok {
				log.Fatalln("Fetched state failed for type assertion")
			}

			// Execute User defined function to process the input record
			output = sm.F(record, curState)
			processDur += time.Since(processStart) // timer

			// Store the timestamp of the input record - this is used to assign
			// timestamp for the output record in Emit()
			sm.Collector.SetCurrentTimestamp(record.GetTimestamp())

			// Call collector to push the output record to the downstream
			sm.Collector.Emit(output)
		} else {
			var curState V
			if sm.WriteOnly {
				// Skip PebbleDB read, operator only writes state
				curState = curState.New().(V)
			} else {
				fetchStart := time.Now()
				// Direct fetch the state from the backend
				curState = stateClient.FetchDirectSimpleState[V](sc, keys[i], sm.StateID)
				fetchDur += time.Since(fetchStart)

			}

			processStart := time.Now()
			// Execute User defined function to process the input record
			output = sm.F(record, curState)
			processDur += time.Since(processStart)

			// Store the timestamp of the input record - this is used to assign
			// timestamp for the output record in Emit()
			sm.Collector.SetCurrentTimestamp(record.GetTimestamp())

			// Call collector to push the output record to the downstream
			sm.Collector.Emit(output)

			flushStart := time.Now()
			// Flush the single state update
			stateClient.FlushDirectSimpleState(sc, keys[i], sm.StateID, curState)
			flushDur += time.Since(flushStart)
		}
	}

	// Flush local cache to StateService
	if !sc.IsCacheDisabled() {
		flushStart := time.Now()
		sm.StateClient.FlushSimpleState()
		flushDur += time.Since(flushStart)
	}
	if sm.MetricCollector != nil {
		totalBatch := time.Since(batchStart)
		sm.MetricCollector.UpdateTotalBatchTime(time.Since(batchStart))
		sm.MetricCollector.UpdateFetchTime(fetchDur)
		sm.MetricCollector.UpdateProcessTime(processDur)
		sm.MetricCollector.UpdateFlushTime(flushDur)

		log.Printf("Avg per-batch time: %.3fms = (Fetch: %.3fms | Process: %.3fms | Flush: %.3fms)",
			float64(totalBatch.Nanoseconds())/1e6,
			float64(fetchDur.Nanoseconds())/1e6,
			float64(processDur.Nanoseconds())/1e6,
			float64(flushDur.Nanoseconds())/1e6,
		)
	}
}

// Validate input type at compile time
func (sm *StatefulMapper[IN, OUT, K, V]) InputTupleType1() IN {
	panic("Uninvokable: this is for compile time check")
}

// Validate output type at compile time
func (sm *StatefulMapper[IN, OUT, K, V]) OutputTupleType1() OUT {
	panic("Uninvokable: this is for compile time check")
}

// Prefetch triggers async state fetch for next batch
func (sm *StatefulMapper[IN, OUT, K, V]) Prefetch() {
	if sm.StateClient.IsCacheDisabled() || !sm.StateClient.IsCrossBatchEnabled() {
		return
	}
	// Peek at next batch (non-blocking)
	nextBatch, _ := sm.Supplier.PeekWorkUnit()
	if nextBatch == nil {
		return
	}

	// Extract keys from next batch
	batch, ok := nextBatch.(*buffer.Batch[IN])
	if !ok {
		return
	}

	keys := make([]K, batch.TotalNumRecords)
	for i, record := range batch.Records[0:batch.TotalNumRecords] {
		keys[i] = sm.KeyAssigner.GetKey(record)
	}

	// Build isolated prefetch artifact for next generation. Regular batch path
	// explicitly consumes it before installing active batch context.
	nextGeneration := atomic.LoadUint64(&sm.batchGeneration) + 1
	sm.StateClient.PrefetchSimpleStateBatch(keys, []uint16{sm.StateID}, nextGeneration)
}
