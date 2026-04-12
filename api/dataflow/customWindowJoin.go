package dataflow

import (
	"encoding/json"
	"log"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/CS-551/HoloStream/api/collector"
	ka "github.com/CS-551/HoloStream/api/keyAssigner"
	"github.com/CS-551/HoloStream/api/stateClient"
	"github.com/CS-551/HoloStream/api/stateClient/stateType"
	"github.com/CS-551/HoloStream/api/tuple"
	"github.com/CS-551/HoloStream/internal/buffer"
	"github.com/CS-551/HoloStream/internal/supplier"
)

// CustomWindowJoin operator supports joining 2 input streams with user-defined
// custom windowing logic through custom timer registration and triggering.

type CustomWindowJoin[OUT, IN1, IN2 tuple.Tuple, K comparable, V1 stateType.StateType, V2 stateType.StateType] struct {
	*StatefulOperatorBase2Upstream[IN1, IN2, K]

	// Join has 2 states
	StateID1 uint16
	StateID2 uint16

	// Timer structure for custom window triggering
	Timer *Timer[K]

	// [stop-and-restart] Protect concurrent access by stop-and-restart
	// MigrateTaskMetadata() when the task is both sender and receiver
	metadataMigrateLock sync.Mutex

	// UDF that takes 1 input record from the 1st upstream and output 0 or more
	// output records
	F1 func(IN1, V1, V2, TimerService, collector.Collector)

	// UDF that takes 1 input record from the 2nd upstream and output 0 or more
	// output records
	F2 func(IN2, V1, V2, TimerService, collector.Collector)

	// UDF that takes the registered timer timestamp and output 0 or more
	// output records
	OnTimer         func(int64, V1, V2, collector.Collector)
	batchGeneration uint64
}

// Type validation at compile time
var _ OperatorWith2InputStream[tuple.Tuple, tuple.Tuple] = (*CustomWindowJoin[tuple.Tuple, tuple.Tuple, tuple.Tuple, any, stateType.StateType, stateType.StateType])(
	nil,
)

var _ OperatorWith1OutputStream[tuple.Tuple] = (*CustomWindowJoin[tuple.Tuple, tuple.Tuple, tuple.Tuple, any, stateType.StateType, stateType.StateType])(
	nil,
)

// API exposed to users to define the operator
func NewCustomWindowJoin[OUT, IN1, IN2 tuple.Tuple, K comparable, V1 stateType.StateType, V2 stateType.StateType](
	name string,
	/*************************** 1st input stream ****************************/
	upstream1 OperatorWith1OutputStream[IN1],
	keyAssigner1 *ka.KeyAssigner[IN1, K],
	f1 func(IN1, V1, V2, TimerService, collector.Collector),
	/*************************** 2nd input stream ****************************/
	upstream2 OperatorWith1OutputStream[IN2],
	keyAssigner2 *ka.KeyAssigner[IN2, K],
	f2 func(IN2, V1, V2, TimerService, collector.Collector),
	/*************************** Timer & OnTimer ***************************/
	onTimer func(int64, V1, V2, collector.Collector),
) *CustomWindowJoin[OUT, IN1, IN2, K, V1, V2] {
	join := &CustomWindowJoin[OUT, IN1, IN2, K, V1, V2]{
		StatefulOperatorBase2Upstream: NewStatefulOperatorBase2Upstream(
			name,
			upstream1,
			keyAssigner1,
			upstream2,
			keyAssigner2,
			stateClient.SimpleStateClient,
		),
		Timer:               NewTimer[K](),
		metadataMigrateLock: sync.Mutex{},
		F1:                  f1,
		F2:                  f2,
		OnTimer:             onTimer,
	}

	// Register state types to StateClient
	join.StateID1 = stateClient.RegisterState[V1](
		join.StateClient,
	)
	join.StateID2 = stateClient.RegisterState[V2](
		join.StateClient,
	)

	// Default supplier is RoundRobinSupplier - 2 upstream operators expected
	join.Supplier = supplier.NewRoundRobinSupplier(name, 2)

	// Default collector is RoundRobinCollector
	// It can be reset to KeybyCollector by calling keyby operation
	join.Collector = collector.NewRoundRobinCollector[OUT](name)

	return join
}

// Implement the interface method ProcessBatch(buffer.WorkUnit)
func (w *CustomWindowJoin[OUT, IN1, IN2, K, V1, V2]) ProcessBatch(
	workUnit buffer.WorkUnit,
	subSupplierName string,
) {
	generation := atomic.AddUint64(&w.batchGeneration, 1)

	switch subSupplierName {
	case w.UpstreamName1:
		processBatchCustomWindowJoin(
			workUnit,
			w.KeyAssigner1,
			w.StateClient,
			w.StateID1,
			w.StateID2,
			w.F1,
			w.Timer,
			w.Collector,
			generation,
		)
	case w.UpstreamName2:
		processBatchCustomWindowJoin(
			workUnit,
			w.KeyAssigner2,
			w.StateClient,
			w.StateID1,
			w.StateID2,
			w.F2,
			w.Timer,
			w.Collector,
			generation,
		)
	default:
		log.Fatalf(
			"CustomWindowJoin: workUnit comes from unexpected SubSupplier %s",
			subSupplierName,
		)
	}
}

// Processing time watermark
func (w *CustomWindowJoin[OUT, IN1, IN2, K, V1, V2]) ProcessProgressedWatermark(
	wm *buffer.Watermark,
) {
	sc := w.StateClient
	// Get all timers that are expired. Keys and timestamps are in order of
	// timestamp from low to high
	keys, timestamps := w.Timer.getExpiredTimers(wm)
	if len(keys) == 0 {
		return
	}

	// Fetch all related states from the state service
	if !sc.IsCacheDisabled() {
		w.StateClient.FetchSimpleState(keys, []uint16{w.StateID1, w.StateID2})
	}

	// Execute OnTimer() for each expired timer in order of timestamp
	var state1 V1
	var state2 V2
	var ok bool
	for i, key := range keys {
		if !sc.IsCacheDisabled() {

			state1, ok = w.StateClient.GetSimpleState(w.StateID1, key).(V1)
			if !ok {
				log.Fatalln("Fetched state1 failed for type assertion")
			}

			state2, ok = w.StateClient.GetSimpleState(w.StateID2, key).(V2)
			if !ok {
				log.Fatalln("Fetched state2 failed for type assertion")
			}

			// Set timestamp for the output record as the timer timestamp
			w.Collector.SetCurrentTimestamp(timestamps[i])

			// Call user-defined OnTimer() function
			w.OnTimer(timestamps[i], state1, state2, w.Collector)

			// Remove the timer from active timers after execution
			w.Timer.remove(key, timestamps[i])
		} else {
			state1 = stateClient.FetchDirectSimpleState[V1](sc, key, w.StateID1)
			state2 = stateClient.FetchDirectSimpleState[V2](sc, key, w.StateID2)

			// Set timestamp for the output record as the timer timestamp
			w.Collector.SetCurrentTimestamp(timestamps[i])

			// Call user-defined OnTimer() function
			w.OnTimer(timestamps[i], state1, state2, w.Collector)

			// Remove the timer from active timers after execution
			w.Timer.remove(key, timestamps[i])

			stateClient.FlushDirectSimpleState(sc, key, w.StateID1, state1)
			stateClient.FlushDirectSimpleState(sc, key, w.StateID2, state2)
		}
	}

	// Flush the related states if there are any updates (update or delete)
	w.StateClient.FlushSimpleState()
}

// [stop-and-restart] Extract in-memory timers for migration
func (w *CustomWindowJoin[OUT, IN1, IN2, K, V1, V2]) FetchMetadataForMigration(
	affectedBuckets map[uint64]struct{},
) []byte {
	keysExamined := make(map[K]uint64)
	timersToBeTransferred := make(map[int64]map[K]bool)

	// Synchronize access to metadata during migration - this task can be
	// sender and receiver at the same time
	w.metadataMigrateLock.Lock()
	for timestamp, keys := range w.Timer.ActiveTimers {
		for key := range keys {
			bucketId, ok := keysExamined[key]
			if !ok {
				bucketId = w.StateClient.GetBucketIdx(key)
				keysExamined[key] = bucketId
			}

			// Find all active timers that fall into affected buckets
			if _, ok := affectedBuckets[bucketId]; ok {

				timersPerTimestamp, ok := timersToBeTransferred[timestamp]
				if !ok {
					timersPerTimestamp = make(map[K]bool)
					timersToBeTransferred[timestamp] = timersPerTimestamp
				}
				timersPerTimestamp[key] = true

				// Delete this active timer from current worker
				w.Timer.remove(key, timestamp)
			}
		}
	}
	w.metadataMigrateLock.Unlock()

	// Serialize timersToBeTransferred to bytes
	res, err := json.Marshal(timersToBeTransferred)
	if err != nil {
		log.Fatalln("Failed to serialize timers for migration:", err)
	}
	return res
}

// [stop-and-restart] Insert migrated window indices to local index
func (w *CustomWindowJoin[OUT, IN1, IN2, K, V1, V2]) InsertMigratedMetadata(
	metadata []byte,
) {
	var receivedTimers map[int64]map[K]bool
	if err := json.Unmarshal(metadata, &receivedTimers); err != nil {
		log.Fatalln("Failed to deserialize migrated timers:", err)
	}

	// Synchronize access to metadata during migration - this task can be
	// sender and receiver at the same time
	w.metadataMigrateLock.Lock()
	for timestamp, keys := range receivedTimers {
		for key := range keys {
			// Add the timer to local Timer
			w.Timer.add(key, timestamp)
		}
	}
	w.metadataMigrateLock.Unlock()
}

// Validate input type at compile time
func (w *CustomWindowJoin[OUT, IN1, IN2, K, V1, V2]) InputTupleType2() (IN1, IN2) {
	panic("Uninvokable: this is for compile time check")
}

// Validate output type at compile time
func (w *CustomWindowJoin[OUT, IN1, IN2, K, V1, V2]) OutputTupleType1() OUT {
	panic("Uninvokable: this is for compile time check")
}

/******************************************************************************
								 	   Timer
******************************************************************************/

// API exposed to users
type TimerService interface {
	// User API: register a timer with the given timestamp
	RegisterTimer(timestamp int64)
}

var _ TimerService = (*Timer[any])(nil)

type Timer[K comparable] struct {
	// Current key being processed - used internally to prepare RegisterTimer()
	// API such that users don't need to pass in the key
	currentKey K

	// Active timers organized by registered timestamp
	ActiveTimers map[int64]map[K]struct{}
}

func NewTimer[K comparable]() *Timer[K] {
	return &Timer[K]{
		ActiveTimers: make(map[int64]map[K]struct{}),
	}
}

// User API: register a timer with the given timestamp. Note: setCurrentKey()
// must be called before this to set the current working key
func (t *Timer[K]) RegisterTimer(timestamp int64) {
	t.add(t.currentKey, timestamp)
}

// Store the current working key before user calls RegisterTimer()
func (t *Timer[K]) setCurrentKey(key K) {
	t.currentKey = key
}

// Helper function to add a timer
func (t *Timer[K]) add(key K, timestamp int64) {
	if _, exists := t.ActiveTimers[timestamp]; !exists {
		t.ActiveTimers[timestamp] = make(map[K]struct{})
	}
	t.ActiveTimers[timestamp][key] = struct{}{}
}

// Remove an active timer
func (t *Timer[K]) remove(key K, timestamp int64) {
	if timersWithSameTimestamp, ok := t.ActiveTimers[timestamp]; ok {
		delete(timersWithSameTimestamp, key)
		if len(timersWithSameTimestamp) == 0 {
			delete(t.ActiveTimers, timestamp)
		}
	}
}

// Get all timers that are expired given the current watermark. Returned keys
// and timestamps are in order of timestamp from low to high
func (t *Timer[K]) getExpiredTimers(curTime *buffer.Watermark) ([]K, []int64) {
	sortedTimestamps := make([]int64, 0)
	totalNumExpiredTimers := 0
	for timestamp, keys := range t.ActiveTimers {
		if timestamp <= curTime.Timestamp {
			sortedTimestamps = append(sortedTimestamps, timestamp)
			totalNumExpiredTimers += len(keys)
		}
	}

	// Sort the timestamps from low to high in place
	slices.Sort(sortedTimestamps)

	expiredKeys := make([]K, 0, totalNumExpiredTimers)
	expiredTimestamps := make([]int64, 0, totalNumExpiredTimers)

	// Fill up the results in order of timestamp such that timer is processed
	// with respect to timestamp order
	for _, timestamp := range sortedTimestamps {
		for key := range t.ActiveTimers[timestamp] {
			expiredKeys = append(expiredKeys, key)
			expiredTimestamps = append(expiredTimestamps, timestamp)
		}
	}
	return expiredKeys, expiredTimestamps
}

/******************************************************************************
							Utils for CustomWindowJoin
******************************************************************************/

func processBatchCustomWindowJoin[IN tuple.Tuple, K comparable, V1 stateType.StateType, V2 stateType.StateType](
	workUnit buffer.WorkUnit,
	keyAssigner *ka.KeyAssigner[IN, K],
	sc *stateClient.StateClient[K],
	stateID1 uint16,
	stateID2 uint16,
	f func(IN, V1, V2, TimerService, collector.Collector),
	timer *Timer[K],
	collector collector.Collector,
	generation uint64,
) {
	batch, ok := workUnit.(*buffer.Batch[IN])
	if !ok {
		log.Fatalln("Failed to convert workUnit to Batch[IN]")
	}

	// Extract all key fields from the batch
	keys := make([]K, batch.TotalNumRecords)
	for i, record := range batch.Records[0:batch.TotalNumRecords] {
		keys[i] = keyAssigner.GetKey(record)
	}

	// Prefetch the batch state to memory before processing
	if !sc.IsCacheDisabled() {
		sc.PrepareSimpleStateBatch(keys, []uint16{stateID1, stateID2}, generation)
	}

	var state1 V1
	var state2 V2
	for i, record := range batch.Records[0:batch.TotalNumRecords] {
		if !sc.IsCacheDisabled() {

			// Get state for current record
			state1, ok = sc.GetSimpleState(stateID1, keys[i]).(V1)
			if !ok {
				log.Fatalln("Fetched state1 failed for type assertion")
			}
			state2, ok = sc.GetSimpleState(stateID2, keys[i]).(V2)
			if !ok {
				log.Fatalln("Fetched state2 failed for type assertion")
			}

			// Set timestamp for the output record as the input record timestamp
			collector.SetCurrentTimestamp(record.GetTimestamp())

			// Set current working key in Timer
			timer.setCurrentKey(keys[i])

			// Call user-defined function
			f(record, state1, state2, timer, collector)
		} else {
			state1 = stateClient.FetchDirectSimpleState[V1](sc, keys[i], stateID1)
			state2 = stateClient.FetchDirectSimpleState[V2](sc, keys[i], stateID2)

			// Set timestamp for the output record as the input record timestamp
			collector.SetCurrentTimestamp(record.GetTimestamp())

			// Set current working key in Timer
			timer.setCurrentKey(keys[i])

			// Call user-defined function
			f(record, state1, state2, timer, collector)

			stateClient.FlushDirectSimpleState(sc, keys[i], stateID1, state1)
			stateClient.FlushDirectSimpleState(sc, keys[i], stateID2, state2)
		}
	}

	// Flush the related states if there are any updates (update or delete)
	if !sc.IsCacheDisabled() {
		sc.FlushSimpleState()
	}
}

// Prefetch triggers async state fetch for next batch
func (w *CustomWindowJoin[OUT, IN1, IN2, K, V1, V2]) Prefetch() {
	if w.StateClient.IsCacheDisabled() || !w.StateClient.IsCrossBatchEnabled() {
		return
	}
	nextBatch, subSupplierName := w.Supplier.PeekWorkUnit()
	if nextBatch == nil {
		return
	}
	nextGeneration := atomic.LoadUint64(&w.batchGeneration) + 1

	var keys []K
	switch subSupplierName {
	case w.UpstreamName1:
		batch, ok := nextBatch.(*buffer.Batch[IN1])
		if !ok {
			return
		}
		keys = make([]K, batch.TotalNumRecords)
		for i, record := range batch.Records[0:batch.TotalNumRecords] {
			keys[i] = w.KeyAssigner1.GetKey(record)
		}
	case w.UpstreamName2:
		batch, ok := nextBatch.(*buffer.Batch[IN2])
		if !ok {
			return
		}
		keys = make([]K, batch.TotalNumRecords)
		for i, record := range batch.Records[0:batch.TotalNumRecords] {
			keys[i] = w.KeyAssigner2.GetKey(record)
		}
	default:
		return
	}

	w.StateClient.PrefetchSimpleStateBatch(keys, []uint16{w.StateID1, w.StateID2}, nextGeneration)
}
