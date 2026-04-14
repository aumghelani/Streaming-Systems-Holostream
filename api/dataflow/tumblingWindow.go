package dataflow

import (
	"encoding/json"
	"log"
	"sync"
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

type TumblingWindow[IN, OUT tuple.Tuple, K comparable, V stateType.StateType] struct {
	*StatefulOperatorBase1Upstream[IN, K]

	// TumblingWindow only has 1 state
	StateID uint16

	// We only support imcremental window now. User define UDFs in aggregator
	Aggregator *Aggregator[IN, OUT, V]

	// Duration of the window
	Duration time.Duration

	// Index to track active windows
	Index *TumblingWindowIndex[K]

	// [stop-and-restart] Protect concurrent access by stop-and-restart
	// MigrateTaskMetadata() when the task is both sender and receiver
	metadataMigrateLock sync.Mutex

	batchGeneration uint64
}

// Type validation at compile time
var _ OperatorWith1InputStream[tuple.Tuple] = (*TumblingWindow[tuple.Tuple, tuple.Tuple, any, stateType.StateType])(
	nil,
)

var _ OperatorWith1OutputStream[tuple.Tuple] = (*TumblingWindow[tuple.Tuple, tuple.Tuple, any, stateType.StateType])(
	nil,
)

// NewTumblingWindow creates a new TumblingWindow struct
func NewTumblingWindow[IN tuple.Tuple, OUT tuple.Tuple, K comparable, V stateType.StateType](
	name string,
	keyAssigner *ka.KeyAssigner[IN, K],
	aggregator *Aggregator[IN, OUT, V],
	duration time.Duration,
) *TumblingWindow[IN, OUT, K, V] {

	// Duration should be positive
	if duration <= 0 {
		log.Fatalln("Duration should be positive")
	}

	tumblingWindow := &TumblingWindow[IN, OUT, K, V]{
		StatefulOperatorBase1Upstream: NewStatefulOperatorBase1Upstream(
			name,
			keyAssigner,
			stateClient.WindowStateClient,
		),
		Aggregator:          aggregator,
		Duration:            duration,
		Index:               NewTumblingWindowIndex[K](),
		metadataMigrateLock: sync.Mutex{},
	}

	// Register state type to StateClient
	tumblingWindow.StateID = stateClient.RegisterState[V](
		tumblingWindow.StateClient,
	)

	// Default supplier is RoundRobinSupplier - 1 upstream operator expected
	tumblingWindow.Supplier = supplier.NewRoundRobinSupplier(name, 1)

	// Default collector is RoundRobinCollector
	// It can be reset to KeybyCollector by calling keyby operation
	tumblingWindow.Collector = collector.NewRoundRobinCollector[OUT](name)

	return tumblingWindow
}

// ProcessBatch processes a batch of records
func (tw *TumblingWindow[IN, OUT, K, V]) ProcessBatch(
	workUnit buffer.WorkUnit,
	subSupplierName string,
) {

	batch, ok := workUnit.(*buffer.Batch[IN])
	if !ok {
		log.Fatalln("Input to ProcessBatch() should be Batch[T]")
	}

	if tw.StateClient.IsCacheDisabled() {
		//log.Println("YOU ARE ENTERING THE CACHE DISABLED BRANCH")

		// (---- start timing comblete batch time ----
		batchStart := time.Now()

		for _, record := range batch.Records[0:batch.TotalNumRecords] {
			key := tw.KeyAssigner.GetKey(record)
			window_start := tw.getWindowStartTime(record.GetTimestamp())

			// (---- start timing the fetch segment ----
			fetchStart := time.Now()

			// read state from pebble
			curState := stateClient.FetchDirectWindowState[V](
				tw.StateClient,
				key,
				window_start,
				tw.StateID,
			)

			if tw.MetricCollector != nil {
				tw.MetricCollector.UpdateFetchTime(time.Since(fetchStart))
			}
			// ---- End of fetch segment ----)

			// init new window if state is empty (First record for this key in this window)
			// init accumulator and register window
			if !curState.HasValue() {
				curState.CopyFrom(tw.Aggregator.NewFunc())
				tw.Index.Add(key, window_start)
			}

			// (---- start timing the process segment ----
			processStart := time.Now()

			// Apply operator logic
			curState.CopyFrom(tw.Aggregator.AddFunc(curState, record))

			if tw.MetricCollector != nil {
				tw.MetricCollector.UpdateProcessTime(time.Since(processStart))
			}

			// ---- End of process segment ----)

			// (---- Start timing the flush segment
			flushStart := time.Now()

			// write state directly back to state backend
			stateClient.FlushDirectWindowState(
				tw.StateClient,
				key,
				window_start,
				tw.StateID,
				curState,
			)

			if tw.MetricCollector != nil {
				tw.MetricCollector.UpdateFlushTime(time.Since(flushStart))
			}
			// ---- End of flush segment ----)
		}

		if tw.MetricCollector != nil {
			tw.MetricCollector.UpdateTotalBatchTime(time.Since(batchStart))
		}
		// ---- End of batch timing ----)

		return
	}

	//log.Println("YOU ARE ENTERING THE CACHE ENABLED BRANCH")
	// (---- start timing comblete batch time ----
	batchStart := time.Now()

	// Extract key fields & timestamps from the batch
	keys := make([]K, batch.TotalNumRecords)
	window_starts := make([]int64, batch.TotalNumRecords)
	for i, record := range batch.Records[0:batch.TotalNumRecords] {
		keys[i] = tw.KeyAssigner.GetKey(record)
		window_starts[i] = tw.getWindowStartTime(record.GetTimestamp())
	}
	generation := atomic.AddUint64(&tw.batchGeneration, 1)

	// (---- start timing the fetch segment ----
	fetchStart := time.Now()

	// Fetch state to local cache
	tw.StateClient.PrepareWindowStateBatch(keys, window_starts, []uint16{tw.StateID}, generation)

	if tw.MetricCollector != nil {
		tw.MetricCollector.UpdateFetchTime(time.Since(fetchStart))
	}
	// ---- End of fetch segment ----)

	// (---- start timing the process segment ----
	processStart := time.Now()

	var window_start int64
	var curState V
	for i, record := range batch.Records[0:batch.TotalNumRecords] {

		// Get window state for current record
		window_start = tw.getWindowStartTime(record.GetTimestamp())
		curState, ok = tw.StateClient.GetWindowState(tw.StateID, keys[i], window_start).(V)
		if !ok {
			log.Fatalln("Fetched state failed for type assertion")
		}

		// If this is a newly created window with empty state, initialize it
		// and add it to the active window index
		if !curState.HasValue() {
			curState.CopyFrom(tw.Aggregator.NewFunc())
			tw.Index.Add(keys[i], window_start)
		}

		// Execute aggregate function
		curState.CopyFrom(tw.Aggregator.AddFunc(curState, record))
	}

	if tw.MetricCollector != nil {
		tw.MetricCollector.UpdateProcessTime(time.Since(processStart))
	}

	// ---- End of process segment ----)

	// (---- Start timing the flush segment
	flushStart := time.Now()

	// Flush the state to the state service
	tw.StateClient.FlushWindowState()

	if tw.MetricCollector != nil {
		tw.MetricCollector.UpdateFlushTime(time.Since(flushStart))
	}
	// ---- End of flush segment ----)

	if tw.MetricCollector != nil {
		tw.MetricCollector.UpdateTotalBatchTime(time.Since(batchStart))
	}
	// ---- End of batch timing ----)
}

// Processing time watermark
func (tw *TumblingWindow[IN, OUT, K, V]) ProcessProgressedWatermark(
	wm *buffer.Watermark,
) {

	keys, timestamps := tw.Index.GetWindowsToBeFired(wm, tw.Duration)

	// Do nothing if there is no window to be fired
	if len(keys) == 0 {
		return
	}

	// Fetch all the closed windows from the state service to local cache first
	tw.StateClient.PrepareWindowStateBatch(keys, timestamps, []uint16{tw.StateID}, 0)

	// Fire all closed window and emit the result
	for i, key := range keys {

		closedWindow, ok := tw.StateClient.GetWindowState(tw.StateID, key, timestamps[i]).(V)
		if !ok {
			log.Fatalln("Fetched state failed for type assertion")
		}

		// Set timestamp for the output record as the end of the window
		tw.Collector.SetCurrentTimestamp(
			timestamps[i] + tw.Duration.Nanoseconds(),
		)

		tw.Collector.Emit(
			tw.Aggregator.OutFunc(closedWindow),
		)

		// Remove the window from the index after firing it
		tw.Index.Remove(key, timestamps[i])
	}

	// Remove fired windows from state service
	tw.StateClient.DeleteAllAndFlush()
}

// [stop-and-restart] Extract window indices for migration
func (tw *TumblingWindow[IN, OUT, K, V]) FetchMetadataForMigration(
	affectedBuckets map[uint64]struct{},
) []byte {

	keysExamined := make(map[K]uint64)
	indexToBeTransferred := make(map[int64]map[K]bool)

	// Synchronize access to metadata during migration - this task can be
	// sender and receiver at the same time
	tw.metadataMigrateLock.Lock()
	for startTime, windows := range tw.Index.Index {

		for key := range windows {
			bucketId, ok := keysExamined[key]
			if !ok {
				bucketId = tw.StateClient.GetBucketIdx(key)
				keysExamined[key] = bucketId
			}

			// Find all active window indices that fall into affected buckets
			if _, ok := affectedBuckets[bucketId]; ok {

				keysPerStartTime, ok := indexToBeTransferred[startTime]
				if !ok {
					keysPerStartTime = make(map[K]bool)
					indexToBeTransferred[startTime] = keysPerStartTime
				}
				keysPerStartTime[key] = true

				// Delete this active window from current worker
				tw.Index.Remove(key, startTime)
			}
		}
	}
	tw.metadataMigrateLock.Unlock()

	// Serialize indexToBeTransferred to bytes
	res, err := json.Marshal(indexToBeTransferred)
	if err != nil {
		log.Fatalln("Failed to serialize window index for migration:", err)
	}
	return res
}

// [stop-and-restart] Insert migrated window indices to local index
func (tw *TumblingWindow[IN, OUT, K, V]) InsertMigratedMetadata(
	metadata []byte,
) {

	var receivedIndex map[int64]map[K]bool
	if err := json.Unmarshal(metadata, &receivedIndex); err != nil {
		log.Fatalln("Failed to deserialize migrated window index:", err)
	}

	// Synchronize access to metadata during migration - this task can be
	// sender and receiver at the same time
	tw.metadataMigrateLock.Lock()
	for startTime, keys := range receivedIndex {
		for key := range keys {

			// Add the window to the local index
			tw.Index.Add(key, startTime)
		}
	}
	tw.metadataMigrateLock.Unlock()
}

// Validate input type at compile time
func (tw *TumblingWindow[IN, OUT, K, V]) InputTupleType1() IN {
	panic("Uninvokable: this is for compile time check")
}

// Validate output type at compile time
func (tw *TumblingWindow[IN, OUT, K, V]) OutputTupleType1() OUT {
	panic("Uninvokable: this is for compile time check")
}

/******************************************************************************
						Util methods for tumbing window
******************************************************************************/

// Calculate the start time of the window
func (tw *TumblingWindow[IN, OUT, K, V]) getWindowStartTime(
	timestamp int64,
) int64 {
	return timestamp - (timestamp % tw.Duration.Nanoseconds())
}

/******************************************************************************
								  Window Index
******************************************************************************/

type TumblingWindowIndex[K comparable] struct {

	// Active windows are organized by start time
	Index map[int64]map[K]struct{}
}

func NewTumblingWindowIndex[K comparable]() *TumblingWindowIndex[K] {

	return &TumblingWindowIndex[K]{
		Index: make(map[int64]map[K]struct{}),
	}
}

// Check if the window exists in the index
func (w *TumblingWindowIndex[K]) Exists(key K, timestamp int64) bool {

	windowsWithSameStartTime, ok := w.Index[timestamp]
	if !ok {
		return false
	}

	_, ok = windowsWithSameStartTime[key]
	return ok
}

// Add a new window to the index
func (w *TumblingWindowIndex[K]) Add(key K, timestamp int64) {

	if _, ok := w.Index[timestamp]; !ok {
		w.Index[timestamp] = make(map[K]struct{})
	}
	w.Index[timestamp][key] = struct{}{}
}

// Remove the window from the index
func (w *TumblingWindowIndex[K]) Remove(key K, timestamp int64) {

	if windowsWithSameStartTime, ok := w.Index[timestamp]; ok {
		delete(windowsWithSameStartTime, key)
		if len(windowsWithSameStartTime) == 0 {
			delete(w.Index, timestamp)
		}
	}
}

// Scan all active windows and fetch the ones to be fired
func (w *TumblingWindowIndex[K]) GetWindowsToBeFired(
	curTime *buffer.Watermark,
	winDuration time.Duration,
) ([]K, []int64) {

	// Windows to be fired are the ones whose end time is <= current time
	threshold := curTime.Timestamp - winDuration.Nanoseconds()

	keys := make([]K, 0)
	timestamps := make([]int64, 0)

	for winStartTime, windows := range w.Index {
		if winStartTime <= threshold {
			for key := range windows {
				keys = append(keys, key)
				timestamps = append(timestamps, winStartTime)
			}
		}
	}

	return keys, timestamps
}

// Prefetch triggers async state fetch for next batch
func (tw *TumblingWindow[IN, OUT, K, V]) Prefetch() {
	if tw.StateClient.IsCacheDisabled() || !tw.StateClient.IsCrossBatchEnabled() {
		return
	}
	nextBatch, _ := tw.Supplier.PeekWorkUnit()
	if nextBatch == nil {
		return
	}

	batch, ok := nextBatch.(*buffer.Batch[IN])
	if !ok {
		return
	}

	keys := make([]K, batch.TotalNumRecords)
	windowStarts := make([]int64, batch.TotalNumRecords)
	for i, record := range batch.Records[0:batch.TotalNumRecords] {
		keys[i] = tw.KeyAssigner.GetKey(record)
		windowStarts[i] = tw.getWindowStartTime(record.GetTimestamp())
	}

	nextGeneration := atomic.LoadUint64(&tw.batchGeneration) + 1
	tw.StateClient.PrefetchWindowStateBatch(keys, windowStarts, []uint16{tw.StateID}, nextGeneration)
}
