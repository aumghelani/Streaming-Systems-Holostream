package stateClient

import (
	"log"
	"reflect"
	"sync"
	"unsafe"

	"github.com/CS-551/HoloStream/api/stateClient/stateCache"
	"github.com/CS-551/HoloStream/api/stateClient/stateType"
	"github.com/CS-551/HoloStream/internal/configuration"
	"github.com/CS-551/HoloStream/internal/keyby/hash"
	"github.com/CS-551/HoloStream/internal/network"
	"github.com/CS-551/HoloStream/state"
)

/*
StateClient bridges the stateful operator and the StateService. It provides APIs
for state access with 2 major functionalities:
1. (de)serialization of keys/values. StateService exposes byte-oriented APIs.
2. Memory caching in operator space - avoid frequent access to StateService. If
   the operator embeds multiple states, StateClient maintains a separate cache
   for each state.

StateClient provides 2 set of APIs:
1. Simple state: regular key-value state
2. Window state: key and its window start time as the compound key
*/

type StateClientType int

const (
	SimpleStateClient StateClientType = iota
	WindowStateClient
)

type StateCacheMode string

const (
	StateCacheModeDisabled   StateCacheMode = "disabled"
	StateCacheModeBatch      StateCacheMode = "batch"
	StateCacheModeCrossBatch StateCacheMode = "cross-batch"
)

type simpleBatchContext[K comparable] struct {
	generation     uint64
	stateIDs       []uint16
	dedupedKeys    []K
	bucketIDs      []int64
	serializedKeys map[uint16][][]byte
}

type simplePrefetchResult[K comparable] struct {
	ctx              *simpleBatchContext[K]
	serializedValues map[uint16][][]byte
	err              error
}

type windowBatchContext[K comparable] struct {
	generation              uint64
	stateIDs                []uint16
	dedupedKeys             []K
	dedupedWindowStartTimes []int64
	bucketIDs               []int64
	serializedKeys          map[uint16][][]byte
}

type windowPrefetchResult[K comparable] struct {
	ctx              *windowBatchContext[K]
	serializedValues map[uint16][][]byte
	err              error
}

type StateClient[K comparable] struct {
	// Copy of current operator ID
	operatorID uint16

	// Pointer to the State Service
	stateService *state.StateService

	// Current state ID counter for register state
	curStateIdCounter uint16

	// Simple state client or Window state client
	stateClientType StateClientType

	// Whether the batch-oriented state cache is disabled via config.
	stateCacheMode StateCacheMode

	// Key hash function used to calculate the bucket idx given the key.
	keyHashFunc hash.HashFunc
	// Total number of buckets
	numBuckets int64
	// Whether append-only updates can be flushed incrementally.
	allowIncrementalSerialization bool

	// Codec for key
	keyEncoder network.EncodeFunc
	keyDecoder network.DecodeFunc
	keySizer   network.SizeFunc

	/**************************************************************************
					Batch-oriented cache (reset for every batch)
	**************************************************************************/

	// Map from StateID to its cache. We support multiple states in StateClient.
	// each state has an ID and its dedicated cache.
	cache map[uint16]stateCache.StateCache[K]
	mu    sync.Mutex

	// Explicit handoff contexts for exact-match simple-state prefetch.
	activeSimpleCtx  *simpleBatchContext[K]
	prefetchedSimple *simplePrefetchResult[K]
	activeWindowCtx  *windowBatchContext[K]
	prefetchedWindow *windowPrefetchResult[K]

	// List of deduplicated user keys for the batch - avoid duplicate state
	// access if same key appears multiple times in the batch
	dedupedKeys []K

	// List of bucket IDs corresponding to dedupedKeys
	bucketIDs []int64

	// Serialized keys for all states. It's used to avoid duplicate
	// serialization in both Fetch() and Flush()
	serializedKeys map[uint16][][]byte

	// [Window State Cache Only] Along with dedupedKeys, window state also needs
	// to track the start time of each window
	dedupedWindowStartTimes []int64
}

/******************************************************************************
					  Init at Job Graph construction time
******************************************************************************/

func NewStateClient[K comparable](
	stateClientType StateClientType,
) *StateClient[K] {
	return &StateClient[K]{
		curStateIdCounter: 0,
		stateClientType:   stateClientType,
		cache:             make(map[uint16]stateCache.StateCache[K]),
	}
}

// Stateful operator should explicitly register its state(s)
func RegisterState[T stateType.StateType, K comparable](
	sc *StateClient[K],
) uint16 {
	curStateID := sc.curStateIdCounter
	sc.curStateIdCounter++

	switch sc.stateClientType {
	case SimpleStateClient:
		sc.cache[curStateID] = stateCache.NewSimpleStateCache[K, T]()
	case WindowStateClient:
		sc.cache[curStateID] = stateCache.NewWindowStateCache[K, T]()
	default:
		log.Fatalf("unknown state client type: %v", sc.stateClientType)
	}

	return curStateID
}

/******************************************************************************
						  Setup at task placement time
******************************************************************************/

func parseStateCacheMode(raw string) StateCacheMode {
	switch StateCacheMode(raw) {
	case StateCacheModeDisabled, StateCacheModeBatch, StateCacheModeCrossBatch:
		return StateCacheMode(raw)

	default:
		log.Fatalf(
			"invalid stateCacheMode %q: expected one of %q, %q, %q",
			raw,
			StateCacheModeDisabled,
			StateCacheModeBatch,
			StateCacheModeCrossBatch,
		)
	}
	return StateCacheModeDisabled
}

func (sc *StateClient[K]) Setup(
	operatorID uint16,
	stateService *state.StateService,
	config *configuration.Configuration,
) {
	sc.operatorID = operatorID
	sc.stateService = stateService
	sc.keyHashFunc = hash.GetKeyHashFunc(config)
	sc.numBuckets = config.NumBuckets

	// Get codec for key
	var key K
	sc.keyEncoder = network.EncodeFuncFromKind(reflect.TypeOf(key).Kind())
	sc.keyDecoder = network.DecodeFuncFromKind(reflect.TypeOf(key).Kind())
	sc.keySizer = network.TupleSizeFuncFromKind(reflect.TypeOf(key).Kind())

	sc.stateCacheMode = parseStateCacheMode(config.StateCacheMode)
	if sc.stateCacheMode == StateCacheModeCrossBatch {
		// Cross-batch caching relies on the worker prefetch hook.
		config.PrefetchBatch = true
	}

	// Setup state cache
	if len(sc.cache) <= 0 {
		log.Fatalln(
			"Check operator implementation: no state registered in state client",
		)
	}

	// Disable incremental serialization at flush for TiKV since it does not
	// support merge operation. Currently missing merge support for memory state
	// backend - disable incremental serialization for memory too.
	sc.allowIncrementalSerialization = config.StateBackendType != "tikv" &&
		config.StateBackendType != "memory"

	for _, cache := range sc.cache {
		cache.Setup(sc.allowIncrementalSerialization, config.CrossBatchCacheCapacity, config.CrossBatchEvictionPolicy)
		if sc.stateCacheMode == StateCacheModeCrossBatch {
			cache.ConfigureSimpleEvictionPolicy(nil, config.CrossBatchCacheCapacity)
			cache.ConfigureWindowEvictionPolicy(nil, config.CrossBatchCacheCapacity)
		}
	}
}

// IsCacheDisabled returns cached disabled flag
func (sc *StateClient[K]) IsCacheDisabled() bool {
	return sc.StateCacheMode() == StateCacheModeDisabled
}

func (sc *StateClient[K]) IsCrossBatchEnabled() bool {
	return sc.StateCacheMode() == StateCacheModeCrossBatch
}

func (sc *StateClient[K]) StateCacheMode() StateCacheMode {
	return sc.stateCacheMode
}

func copyStateIDs(stateIDs []uint16) []uint16 {
	stateIDsCopy := make([]uint16, len(stateIDs))
	copy(stateIDsCopy, stateIDs)
	return stateIDsCopy
}

func (sc *StateClient[K]) buildSimpleBatchContext(
	keys []K,
	stateIDs []uint16,
	generation uint64,
) *simpleBatchContext[K] {
	keysSeen := make(map[K]struct{})
	dedupedKeys := make([]K, 0, len(keys))
	for _, key := range keys {
		if _, ok := keysSeen[key]; ok {
			continue
		}
		keysSeen[key] = struct{}{}
		dedupedKeys = append(dedupedKeys, key)
	}

	ctx := &simpleBatchContext[K]{
		generation:     generation,
		stateIDs:       copyStateIDs(stateIDs),
		dedupedKeys:    dedupedKeys,
		bucketIDs:      make([]int64, len(dedupedKeys)),
		serializedKeys: make(map[uint16][][]byte),
	}
	for _, stateID := range stateIDs {
		ctx.serializedKeys[stateID] = make([][]byte, 0, len(dedupedKeys))
	}

	for i, key := range dedupedKeys {
		stateID := stateIDs[0]
		serializedKey, bucketID := sc.encodeSimpleKey(key, stateID)
		ctx.bucketIDs[i] = bucketID
		ctx.serializedKeys[stateID] = append(ctx.serializedKeys[stateID], serializedKey)
		sc.serializeMultiStateKeysForContext(ctx.serializedKeys, serializedKey, stateIDs[1:])
	}

	return ctx
}

func (sc *StateClient[K]) serializeMultiStateKeysForContext(
	serializedKeys map[uint16][][]byte,
	serializedKey []byte,
	stateIDs []uint16,
) {
	for _, stateID := range stateIDs {
		serializedKeyCopy := make([]byte, len(serializedKey))
		copy(serializedKeyCopy, serializedKey)
		sc.encodeStateID(serializedKeyCopy, stateID)
		serializedKeys[stateID] = append(serializedKeys[stateID], serializedKeyCopy)
	}
}

func simpleBatchContextMatches[K comparable](
	expected *simpleBatchContext[K],
	prefetched *simpleBatchContext[K],
) bool {
	if expected == nil || prefetched == nil {
		return false
	}
	if expected.generation != prefetched.generation || len(expected.stateIDs) != len(prefetched.stateIDs) || len(expected.dedupedKeys) != len(prefetched.dedupedKeys) {
		return false
	}
	for i, stateID := range expected.stateIDs {
		if prefetched.stateIDs[i] != stateID {
			return false
		}
	}
	for i, key := range expected.dedupedKeys {
		if prefetched.dedupedKeys[i] != key {
			return false
		}
	}
	return true
}

func (sc *StateClient[K]) fetchSimpleStateValues(
	ctx *simpleBatchContext[K],
) map[uint16][][]byte {
	return sc.stateService.GetManyMultiState(
		sc.operatorID,
		ctx.serializedKeys,
		ctx.bucketIDs,
	)
}

func (sc *StateClient[K]) fetchSimpleStateBatchModeFromContext(
	ctx *simpleBatchContext[K],
) int {
	serializedValues := sc.fetchSimpleStateValues(ctx)
	for stateID, stateCache := range sc.cache {
		if values, ok := serializedValues[stateID]; ok {
			stateCache.SetSimpleStateCache(ctx.dedupedKeys, values)
		} else {
			stateCache.CleanUp()
		}
	}

	numFetchedKeys := 0
	for _, values := range serializedValues {
		numFetchedKeys += len(values)
	}
	return numFetchedKeys
}

func (sc *StateClient[K]) fetchSimpleStateCrossBatchFromContext(
	ctx *simpleBatchContext[K],
) int {
	missKeys := make([]K, 0)
	missIdxs := make([]int, 0)
	for i, key := range ctx.dedupedKeys {
		keyMissing := false
		for _, stateID := range ctx.stateIDs {
			if !sc.cache[stateID].HasSimpleState(key) {
				keyMissing = true
				break
			}
		}
		if keyMissing {
			missKeys = append(missKeys, key)
			missIdxs = append(missIdxs, i)
		}
	}
	if len(missKeys) == 0 {
		return 0
	}

	missSerializedKeys := make(map[uint16][][]byte)
	missBucketIDs := make([]int64, 0, len(missKeys))
	for _, stateID := range ctx.stateIDs {
		missSerializedKeys[stateID] = make([][]byte, 0, len(missKeys))
	}
	for _, idx := range missIdxs {
		missBucketIDs = append(missBucketIDs, ctx.bucketIDs[idx])
		for _, stateID := range ctx.stateIDs {
			missSerializedKeys[stateID] = append(missSerializedKeys[stateID], ctx.serializedKeys[stateID][idx])
		}
	}

	serializedValues := sc.stateService.GetManyMultiState(
		sc.operatorID,
		missSerializedKeys,
		missBucketIDs,
	)
	for _, stateID := range ctx.stateIDs {
		if values, ok := serializedValues[stateID]; ok {
			for i := range values {
				key := missKeys[i]
				//evictedKey, evictedVal, evictedBool := sc.cache[stateID].PutSimpleStateFromSerialized(key, values[i]) // save the vals returned by PutSimpleStateetc
				if !sc.cache[stateID].HasSimpleState(key) {
					sc.cache[stateID].PutSimpleStateFromSerialized(key, values[i])
				}
			}
		}
	}

	numFetchedKeys := 0
	for _, values := range serializedValues {
		numFetchedKeys += len(values)
	}
	return numFetchedKeys
}

func (sc *StateClient[K]) buildWindowBatchContext(
	keys []K,
	timestamps []int64,
	stateIDs []uint16,
	generation uint64,
) *windowBatchContext[K] {
	keysSeen := make(map[K]map[int64]struct{})
	dedupedKeys := make([]K, 0, len(keys))
	dedupedWindowStartTimes := make([]int64, 0, len(timestamps))
	for i := range keys {
		windowsPerKey, ok := keysSeen[keys[i]]
		if ok {
			if _, ok := windowsPerKey[timestamps[i]]; ok {
				continue
			}
			windowsPerKey[timestamps[i]] = struct{}{}
		} else {
			keysSeen[keys[i]] = map[int64]struct{}{timestamps[i]: {}}
		}
		dedupedKeys = append(dedupedKeys, keys[i])
		dedupedWindowStartTimes = append(dedupedWindowStartTimes, timestamps[i])
	}

	ctx := &windowBatchContext[K]{
		generation:              generation,
		stateIDs:                copyStateIDs(stateIDs),
		dedupedKeys:             dedupedKeys,
		dedupedWindowStartTimes: dedupedWindowStartTimes,
		bucketIDs:               make([]int64, len(dedupedKeys)),
		serializedKeys:          make(map[uint16][][]byte),
	}
	for _, stateID := range stateIDs {
		ctx.serializedKeys[stateID] = make([][]byte, 0, len(dedupedKeys))
	}

	for i, key := range dedupedKeys {
		stateID := stateIDs[0]
		serializedKey, bucketID := sc.encodeWindowKey(
			key,
			dedupedWindowStartTimes[i],
			stateID,
		)
		ctx.bucketIDs[i] = bucketID
		ctx.serializedKeys[stateID] = append(ctx.serializedKeys[stateID], serializedKey)
		sc.serializeMultiStateWindowKeysForContext(ctx.serializedKeys, serializedKey, stateIDs[1:])
	}

	return ctx
}

func (sc *StateClient[K]) serializeMultiStateWindowKeysForContext(
	serializedKeys map[uint16][][]byte,
	serializedKey []byte,
	stateIDs []uint16,
) {
	for _, stateID := range stateIDs {
		serializedKeyCopy := make([]byte, len(serializedKey))
		copy(serializedKeyCopy, serializedKey)
		sc.encodeStateID(serializedKeyCopy, stateID)
		serializedKeys[stateID] = append(serializedKeys[stateID], serializedKeyCopy)
	}
}

func windowBatchContextMatches[K comparable](
	expected *windowBatchContext[K],
	prefetched *windowBatchContext[K],
) bool {
	if expected == nil || prefetched == nil {
		return false
	}
	if expected.generation != prefetched.generation || len(expected.stateIDs) != len(prefetched.stateIDs) || len(expected.dedupedKeys) != len(prefetched.dedupedKeys) || len(expected.dedupedWindowStartTimes) != len(prefetched.dedupedWindowStartTimes) {
		return false
	}
	for i, stateID := range expected.stateIDs {
		if prefetched.stateIDs[i] != stateID {
			return false
		}
	}
	for i, key := range expected.dedupedKeys {
		if prefetched.dedupedKeys[i] != key || prefetched.dedupedWindowStartTimes[i] != expected.dedupedWindowStartTimes[i] {
			return false
		}
	}
	return true
}

func (sc *StateClient[K]) fetchWindowStateValues(
	ctx *windowBatchContext[K],
) map[uint16][][]byte {
	return sc.stateService.GetManyMultiState(
		sc.operatorID,
		ctx.serializedKeys,
		ctx.bucketIDs,
	)
}

func (sc *StateClient[K]) fetchWindowStateBatchModeFromContext(
	ctx *windowBatchContext[K],
) int {
	serializedValues := sc.fetchWindowStateValues(ctx)
	for stateID, stateCache := range sc.cache {
		if values, ok := serializedValues[stateID]; ok {
			stateCache.SetWindowStateCache(
				ctx.dedupedKeys,
				ctx.dedupedWindowStartTimes,
				values,
			)
		} else {
			stateCache.CleanUp()
		}
	}

	numFetchedKeys := 0
	for _, values := range serializedValues {
		numFetchedKeys += len(values)
	}
	return numFetchedKeys
}

func (sc *StateClient[K]) fetchWindowStateCrossBatchFromContext(
	ctx *windowBatchContext[K],
) int {
	missKeys := make([]K, 0)
	missTimestamps := make([]int64, 0)
	missIdxs := make([]int, 0)
	for i, key := range ctx.dedupedKeys {
		windowStart := ctx.dedupedWindowStartTimes[i]
		pairMissing := false
		for _, stateID := range ctx.stateIDs {
			if !sc.cache[stateID].HasWindowState(key, windowStart) {
				pairMissing = true
				break
			}
		}
		if pairMissing {
			missKeys = append(missKeys, key)
			missTimestamps = append(missTimestamps, windowStart)
			missIdxs = append(missIdxs, i)
		}
	}
	if len(missKeys) == 0 {
		return 0
	}

	missSerializedKeys := make(map[uint16][][]byte)
	missBucketIDs := make([]int64, 0, len(missKeys))
	for _, stateID := range ctx.stateIDs {
		missSerializedKeys[stateID] = make([][]byte, 0, len(missKeys))
	}
	for _, idx := range missIdxs {
		missBucketIDs = append(missBucketIDs, ctx.bucketIDs[idx])
		for _, stateID := range ctx.stateIDs {
			missSerializedKeys[stateID] = append(missSerializedKeys[stateID], ctx.serializedKeys[stateID][idx])
		}
	}

	serializedValues := sc.stateService.GetManyMultiState(
		sc.operatorID,
		missSerializedKeys,
		missBucketIDs,
	)
	for _, stateID := range ctx.stateIDs {
		if values, ok := serializedValues[stateID]; ok {
			for i := range values {
				key := missKeys[i]
				windowStart := missTimestamps[i]
				if !sc.cache[stateID].HasWindowState(key, windowStart) {
					sc.cache[stateID].PutWindowStateFromSerialized(key, windowStart, values[i])
				}
			}
		}
	}

	numFetchedKeys := 0
	for _, values := range serializedValues {
		numFetchedKeys += len(values)
	}
	return numFetchedKeys
}

// publishWindowPrefetchResult keeps newest window prefetch result by generation.
func (sc *StateClient[K]) publishWindowPrefetchResult(result *windowPrefetchResult[K]) {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	if sc.prefetchedWindow != nil && sc.prefetchedWindow.ctx != nil && sc.prefetchedWindow.ctx.generation >= result.ctx.generation {
		return
	}
	sc.prefetchedWindow = result
}

// consumeWindowPrefetchResult returns prefetched window result for exact matching batch only.
func (sc *StateClient[K]) consumeWindowPrefetchResult(
	ctx *windowBatchContext[K],
) (*windowPrefetchResult[K], bool) {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	if sc.prefetchedWindow == nil || sc.prefetchedWindow.ctx == nil {
		return nil, false
	}
	if !windowBatchContextMatches(ctx, sc.prefetchedWindow.ctx) {
		return nil, false
	}
	result := sc.prefetchedWindow
	sc.prefetchedWindow = nil
	return result, true
}

// installActiveWindowContext binds flush to current prepared window batch.
func (sc *StateClient[K]) installActiveWindowContext(ctx *windowBatchContext[K]) {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	sc.activeWindowCtx = ctx
}

// clearActiveWindowContext clears current window batch after flush completes.
func (sc *StateClient[K]) clearActiveWindowContext(ctx *windowBatchContext[K]) {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	if sc.activeWindowCtx == ctx {
		sc.activeWindowCtx = nil
	}
}

func (sc *StateClient[K]) activeWindowContext() *windowBatchContext[K] {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	return sc.activeWindowCtx
}

// reconcileWindowPrefetchResult installs prefetched windows only for cache misses.
func (sc *StateClient[K]) reconcileWindowPrefetchResult(
	result *windowPrefetchResult[K],
) int {
	if result == nil {
		return 0
	}
	inserted := 0
	for _, stateID := range result.ctx.stateIDs {
		values, ok := result.serializedValues[stateID]
		if !ok {
			continue
		}
		for i, key := range result.ctx.dedupedKeys {
			windowStart := result.ctx.dedupedWindowStartTimes[i]
			if sc.cache[stateID].HasWindowState(key, windowStart) {
				continue
			}
			sc.cache[stateID].PutWindowStateFromSerialized(key, windowStart, values[i])
			inserted++
		}
	}
	return inserted
}

// PrepareWindowStateBatch binds current window batch and fills cache from prefetch plus misses.
func (sc *StateClient[K]) PrepareWindowStateBatch(
	keys []K,
	timestamps []int64,
	stateIDs []uint16,
	generation uint64,
) int {
	if sc.stateClientType == SimpleStateClient {
		log.Fatalln("For Simple state client, use FetchSimpleState()")
	}
	if len(keys) == 0 {
		log.Fatalf("Empty keys to fetch")
	}
	if len(keys) != len(timestamps) {
		log.Fatalf("Keys and timestamps must have the same length")
	}
	sc.validateStateIDs(stateIDs)

	ctx := sc.buildWindowBatchContext(keys, timestamps, stateIDs, generation)
	fetched := 0
	if sc.stateCacheMode == StateCacheModeCrossBatch {
		if result, ok := sc.consumeWindowPrefetchResult(ctx); ok {
			fetched += sc.reconcileWindowPrefetchResult(result)
		}
		fetched += sc.fetchWindowStateCrossBatchFromContext(ctx)
	} else {
		fetched += sc.fetchWindowStateBatchModeFromContext(ctx)
	}
	sc.installActiveWindowContext(ctx)
	return fetched
}

// PrefetchWindowStateBatch fetches exact next window batch without mutating active context.
func (sc *StateClient[K]) PrefetchWindowStateBatch(
	keys []K,
	timestamps []int64,
	stateIDs []uint16,
	generation uint64,
) {
	if sc.stateClientType == SimpleStateClient || sc.stateCacheMode != StateCacheModeCrossBatch || len(keys) == 0 {
		return
	}
	ctx := sc.buildWindowBatchContext(keys, timestamps, stateIDs, generation)
	result := &windowPrefetchResult[K]{
		ctx:              ctx,
		serializedValues: sc.fetchWindowStateValues(ctx),
	}
	sc.publishWindowPrefetchResult(result)
}

// publishSimplePrefetchResult keeps newest simple-state prefetch result by generation.
func (sc *StateClient[K]) publishSimplePrefetchResult(result *simplePrefetchResult[K]) {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	if sc.prefetchedSimple != nil && sc.prefetchedSimple.ctx != nil && sc.prefetchedSimple.ctx.generation >= result.ctx.generation {
		return
	}
	sc.prefetchedSimple = result
}

// consumeSimplePrefetchResult returns prefetched simple-state result for exact matching batch only.
func (sc *StateClient[K]) consumeSimplePrefetchResult(
	ctx *simpleBatchContext[K],
) (*simplePrefetchResult[K], bool) {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	if sc.prefetchedSimple == nil || sc.prefetchedSimple.ctx == nil {
		return nil, false
	}
	if !simpleBatchContextMatches(ctx, sc.prefetchedSimple.ctx) {
		return nil, false
	}
	result := sc.prefetchedSimple
	sc.prefetchedSimple = nil
	return result, true
}

// installActiveSimpleContext binds flush to current prepared simple-state batch.
func (sc *StateClient[K]) installActiveSimpleContext(ctx *simpleBatchContext[K]) {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	sc.activeSimpleCtx = ctx
}

// clearActiveSimpleContext clears current simple-state batch after flush completes.
func (sc *StateClient[K]) clearActiveSimpleContext(ctx *simpleBatchContext[K]) {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	if sc.activeSimpleCtx == ctx {
		sc.activeSimpleCtx = nil
	}
}

func (sc *StateClient[K]) activeSimpleContext() *simpleBatchContext[K] {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	return sc.activeSimpleCtx
}

// reconcileSimplePrefetchResult installs prefetched values only for cache misses.
func (sc *StateClient[K]) reconcileSimplePrefetchResult(
	result *simplePrefetchResult[K],
) int {
	if result == nil {
		return 0
	}
	inserted := 0
	for _, stateID := range result.ctx.stateIDs {
		values, ok := result.serializedValues[stateID]
		if !ok {
			continue
		}
		for i, key := range result.ctx.dedupedKeys {
			if sc.cache[stateID].HasSimpleState(key) {
				continue
			}
			sc.cache[stateID].PutSimpleStateFromSerialized(key, values[i])
			inserted++
		}
	}
	return inserted
}

// PrepareSimpleStateBatch binds current batch and fills cache from prefetch plus misses.
func (sc *StateClient[K]) PrepareSimpleStateBatch(
	keys []K,
	stateIDs []uint16,
	generation uint64,
) int {
	if sc.stateClientType == WindowStateClient {
		log.Fatalln("For window state client, use FetchWindowState()")
	}
	if len(keys) == 0 {
		log.Fatalf("Empty keys to fetch")
	}
	sc.validateStateIDs(stateIDs)

	ctx := sc.buildSimpleBatchContext(keys, stateIDs, generation)
	fetched := 0
	if sc.stateCacheMode == StateCacheModeCrossBatch {
		if result, ok := sc.consumeSimplePrefetchResult(ctx); ok {
			fetched += sc.reconcileSimplePrefetchResult(result)
		}
		fetched += sc.fetchSimpleStateCrossBatchFromContext(ctx)
	} else {
		fetched += sc.fetchSimpleStateBatchModeFromContext(ctx)
	}
	sc.installActiveSimpleContext(ctx)
	return fetched
}

// PrefetchSimpleStateBatch fetches exact next batch without mutating active context.
func (sc *StateClient[K]) PrefetchSimpleStateBatch(
	keys []K,
	stateIDs []uint16,
	generation uint64,
) {
	if sc.stateClientType == WindowStateClient || sc.stateCacheMode != StateCacheModeCrossBatch || len(keys) == 0 {
		return
	}
	ctx := sc.buildSimpleBatchContext(keys, stateIDs, generation)
	result := &simplePrefetchResult[K]{
		ctx:              ctx,
		serializedValues: sc.fetchSimpleStateValues(ctx),
	}
	sc.publishSimplePrefetchResult(result)
}

/******************************************************************************
						StateClient APIs for Simple State
******************************************************************************/

func (sc *StateClient[K]) handleEviction(stateID uint16, evictedKey K, evictedVal any) {
	stateVal, ok := evictedVal.(stateType.StateType)
	if !ok || !stateVal.HasValue() {
		return
	}
	serializedKey, _ := sc.encodeSimpleKey(evictedKey, stateID)
	if stateVal.IsUpdated() || (!sc.allowIncrementalSerialization && stateVal.IsAppended()) {
		serializedValue := stateVal.Serialize(stateVal.GetTupleSizer(), stateVal.GetTupleEncoder())
		sc.stateService.SetOne(serializedKey, serializedValue)
	} else if stateVal.IsDeleted() {
		sc.stateService.DeleteOne(serializedKey)
	} else if stateVal.IsAppended() {
		serializedValue := stateVal.SerializeInc(stateVal.GetTupleSizer(), stateVal.GetTupleEncoder()
	}
}

// FetchSingleSimpleState is a thin wrapper around FetchSimpleState to fetch a
// single record
func (sc *StateClient[K]) FetchSingleSimpleState(
	key K,
	stateIDs []uint16,
) int {
	return sc.FetchSimpleState([]K{key}, stateIDs)
}

// FetchDirectSimpleState bypasses StateClient cache and reads one state value
// directly from StateService.
func FetchDirectSimpleState[T stateType.StateType, K comparable](
	sc *StateClient[K],
	key K,
	stateID uint16,
) T {
	if sc.stateClientType == WindowStateClient {
		log.Fatalln("For window state client, use FetchDirectWindowState()")
	}

	sc.validateStateIDs([]uint16{stateID})

	serializedKey, _ := sc.encodeSimpleKey(key, stateID)
	serializedValue := sc.stateService.GetOne(serializedKey)

	var stateVal T
	stateVal = stateVal.New().(T)
	if len(serializedValue) > 0 {
		stateVal.Deserialize(stateVal.GetTupleDecoder(), serializedValue)
	}

	return stateVal
}

// FlushDirectSimpleState bypasses StateClient cache and writes one state value
// directly to StateService.
func FlushDirectSimpleState[T stateType.StateType, K comparable](
	sc *StateClient[K],
	key K,
	stateID uint16,
	stateVal T,
) {
	if sc.stateClientType == WindowStateClient {
		log.Fatalln("For window state client, use FlushDirectWindowState()")
	}

	sc.validateStateIDs([]uint16{stateID})

	serializedKey, _ := sc.encodeSimpleKey(key, stateID)

	if !stateVal.HasValue() {
		return
	}
	if stateVal.IsDeleted() {
		sc.stateService.DeleteOne(serializedKey)
		return
	}
	if stateVal.IsUpdated() ||
		(!sc.allowIncrementalSerialization && stateVal.IsAppended()) {
		serializedValue := stateVal.Serialize(
			stateVal.GetTupleSizer(),
			stateVal.GetTupleEncoder(),
		)
		sc.stateService.SetOne(serializedKey, serializedValue)
		return
	}
	if stateVal.IsAppended() {
		serializedValue := stateVal.SerializeInc(
			stateVal.GetTupleSizer(),
			stateVal.GetTupleEncoder(),
		)
		sc.stateService.MergeOne(serializedKey, serializedValue)
	}
}

// FetchDirectWindowState bypasses StateClient cache and reads one window state
// value directly from StateService.
func FetchDirectWindowState[T stateType.StateType, K comparable](sc *StateClient[K], key K, windowStartTime int64, stateID uint16) T {
	if sc.stateClientType == SimpleStateClient {
		log.Fatalln("For simple state client, use FetchDirectSimpleState()")
	}

	sc.validateStateIDs([]uint16{stateID})

	// Encode key with window start time
	serializedKey, _ := sc.encodeWindowKey(key, windowStartTime, stateID)
	// Read directly from Pebble
	serializedValue := sc.stateService.GetOne(serializedKey)

	// Deserialize into a temp state object
	var stateVal T
	stateVal = stateVal.New().(T)
	if len(serializedValue) > 0 {
		stateVal.Deserialize(stateVal.GetTupleDecoder(), serializedValue)
	}

	return stateVal
}

// FlushDirectWindowState bypasses StateClient cache and writes one window state
// value directly to StateService.
func FlushDirectWindowState[T stateType.StateType, K comparable](sc *StateClient[K], key K, windowStartTime int64, stateID uint16, stateVal T) {
	if sc.stateClientType == SimpleStateClient {
		log.Fatalln("For simple state client, use FlushDirectSimpleState()")
	}

	sc.validateStateIDs([]uint16{stateID})

	// Encode key with window start time
	serializedKey, _ := sc.encodeWindowKey(key, windowStartTime, stateID)

	if !stateVal.HasValue() {
		return
	}

	if stateVal.IsDeleted() {
		sc.stateService.DeleteOne(serializedKey)
		return
	}

	if stateVal.IsUpdated() || (!sc.allowIncrementalSerialization && stateVal.IsAppended()) {
		serializedValue := stateVal.Serialize(stateVal.GetTupleSizer(), stateVal.GetTupleEncoder())
		sc.stateService.SetOne(serializedKey, serializedValue)
		return
	}

	if stateVal.IsAppended() {
		serializedValue := stateVal.SerializeInc(stateVal.GetTupleSizer(), stateVal.GetTupleEncoder())
		sc.stateService.MergeOne(serializedKey, serializedValue)
	}
}

// Fetch simple state from StateService to memory cache for specified state IDs
// 1. Serialize requested keys
// 2. Request StateSerive
// 3. Deserialize obtained values
// 4. Update local StateClient cache
// Return the number of fetched keys - same user key with multiple states are
// counted multiple times. If key not found in state service, it is counted as
// fetched as well since it is set to empty state in cache.
func (sc *StateClient[K]) FetchSimpleState(keys []K, stateIDs []uint16) int {
	if sc.stateClientType == WindowStateClient {
		log.Fatalln("For window state client, use FetchWindowState()")
	}
	if len(keys) == 0 {
		log.Fatalf("Empty keys to fetch")
	}
	sc.validateStateIDs(stateIDs)

	// Branch based on cache mode
	if sc.stateCacheMode == StateCacheModeCrossBatch {
		return sc.fetchSimpleStateCrossBatch(keys, stateIDs)
	}

	// Batch mode: existing behavior
	// De-duplicate keys to avoid duplicate fetch from StateService
	keysSeen := make(map[K]struct{})
	sc.dedupedKeys = make([]K, 0, len(keys))
	for _, key := range keys {
		if _, ok := keysSeen[key]; !ok {
			keysSeen[key] = struct{}{}
			sc.dedupedKeys = append(sc.dedupedKeys, key)
		}
	}

	// Allocate space for serialized keys
	sc.serializedKeys = make(map[uint16][][]byte)
	for _, stateID := range stateIDs {
		sc.serializedKeys[stateID] = make([][]byte, 0, len(sc.dedupedKeys))
	}

	// Serialize keys
	sc.bucketIDs = make([]int64, len(sc.dedupedKeys))
	for i, key := range sc.dedupedKeys {

		// Serialize the key for the 1st state (the 1st state id won't be empty)
		stateID := stateIDs[0]
		serializedKey, bucketId := sc.encodeSimpleKey(key, stateID)
		sc.bucketIDs[i] = bucketId
		sc.serializedKeys[stateID] = append(
			sc.serializedKeys[stateID],
			serializedKey,
		)

		// Serialize the key for multi-state operators
		sc.serializeMultiStateKeys(serializedKey, stateIDs[1:])
	}

	// Fetch state values from StateService
	serializedValues := sc.stateService.GetManyMultiState(
		sc.operatorID,
		sc.serializedKeys,
		sc.bucketIDs,
	)

	// For fetched state, reset their cache accordingly. For state that is not
	// requested, clean up the cache for safety.
	for stateID, stateCache := range sc.cache {
		if values, ok := serializedValues[stateID]; ok {
			evictedKeys, evictedVals := stateCache.SetSimpleStateCache(sc.dedupedKeys, values)
			//
			if len(evictedKeys) > 0 {
				for i, evictedKey := range evictedKeys {
					stateVal := evictedVals[i].(stateType.StateType) //  cast val to stateType
					serializedKey, _ := sc.encodeSimpleKey(evictedKey, stateID)
					serializedValue := stateVal.Serialize(stateVal.GetTupleSizer(), stateVal.GetTupleEncoder()) // serialize value
					sc.stateService.SetOne(serializedKey, serializedValue)                                      // flush to backend
				}
				continue
			}
		} else {
			stateCache.CleanUp()
		}
	}

	// Return the number of fetched keys (counting same user key with multiple
	// states multiple times). If key not found in state service, it is counted
	// as fetched as well since it is set to empty state in cache.
	numFetchedKeys := 0
	for _, values := range serializedValues {
		numFetchedKeys += len(values)
	}
	return numFetchedKeys
}

// fetchSimpleStateCrossBatch implements cross-batch caching for simple state.
// It checks the cache first and only fetches keys that are not already in the cache.
func (sc *StateClient[K]) fetchSimpleStateCrossBatch(keys []K, stateIDs []uint16) int {
	// De-duplicate keys to avoid duplicate fetch from StateService
	keysSeen := make(map[K]struct{})
	sc.dedupedKeys = make([]K, 0, len(keys))
	for _, key := range keys {
		if _, ok := keysSeen[key]; !ok {
			keysSeen[key] = struct{}{}
			sc.dedupedKeys = append(sc.dedupedKeys, key)
		}
	}

	// Allocate space for serialized keys (for current batch context)
	sc.serializedKeys = make(map[uint16][][]byte)
	for _, stateID := range stateIDs {
		sc.serializedKeys[stateID] = make([][]byte, 0, len(sc.dedupedKeys))
	}

	// Serialize keys
	sc.bucketIDs = make([]int64, len(sc.dedupedKeys))

	// Find which keys are already in cache (hits) vs not in cache (misses)
	missKeys := make([]K, 0)
	missIdxs := make([]int, 0)

	for i, key := range sc.dedupedKeys {
		// Serialize the key for the 1st state
		stateID := stateIDs[0]
		serializedKey, bucketId := sc.encodeSimpleKey(key, stateID)
		sc.bucketIDs[i] = bucketId
		sc.serializedKeys[stateID] = append(
			sc.serializedKeys[stateID],
			serializedKey,
		)

		// Serialize the key for multi-state operators
		sc.serializeMultiStateKeys(serializedKey, stateIDs[1:])

		// Treat key as cache miss if any requested state is missing. Otherwise a
		// multi-state simple operator could skip fetch and later fail on missing
		// state entries for non-primary state IDs.
		keyMissing := false
		for _, stateID := range stateIDs {
			if !sc.cache[stateID].HasSimpleState(key) {
				keyMissing = true
				break
			}
		}
		if keyMissing {
			missKeys = append(missKeys, key)
			missIdxs = append(missIdxs, i)
		}
	}

	// If all keys are hits (cache hit for all), return 0 fetched
	if len(missKeys) == 0 {
		return 0
	}

	// Build serialized keys for miss keys only
	missSerializedKeys := make(map[uint16][][]byte)
	missBucketIDs := make([]int64, 0, len(missKeys))
	for _, stateID := range stateIDs {
		missSerializedKeys[stateID] = make([][]byte, 0, len(missKeys))
	}

	for _, oldIdx := range missIdxs {
		key := sc.dedupedKeys[oldIdx]
		stateID := stateIDs[0]
		serializedKey, bucketId := sc.encodeSimpleKey(key, stateID)
		missBucketIDs = append(missBucketIDs, bucketId)
		missSerializedKeys[stateID] = append(missSerializedKeys[stateID], serializedKey)
		for _, stateID := range stateIDs[1:] {
			serializedKeyCopy := make([]byte, len(serializedKey))
			copy(serializedKeyCopy, serializedKey)
			sc.encodeStateID(serializedKeyCopy, stateID)
			missSerializedKeys[stateID] = append(
				missSerializedKeys[stateID],
				serializedKeyCopy,
			)
		}
	}

	// Fetch only miss keys from StateService
	serializedValues := sc.stateService.GetManyMultiState(
		sc.operatorID,
		missSerializedKeys,
		missBucketIDs,
	)

	// Insert fetched values into cache (only for misses)
	// Note: we don't overwrite existing entries - local state wins
	for _, stateID := range stateIDs {
		if values, ok := serializedValues[stateID]; ok {
			for i := range values {
				key := missKeys[i]
				// Only insert if not already in cache (defensive)
				if !sc.cache[stateID].HasSimpleState(key) {
					sc.cache[stateID].PutSimpleStateFromSerialized(key, values[i])
				}
			}
		}
	}

	// Return the number of fetched keys
	numFetchedKeys := 0
	for _, values := range serializedValues {
		numFetchedKeys += len(values)
	}
	return numFetchedKeys
}

// flushSimpleStateCrossBatch implements cross-batch flush for simple state.
// It flushes current batch keys and marks them clean, but keeps entries in cache.
func (sc *StateClient[K]) flushSimpleStateCrossBatch() (int, int, int) {
	// Prepare serialized data for data service APIs. We group all requests
	// into 3 types: overwrite, merge, and delete
	allSerializedKeysToWrite := make(map[uint16][][]byte)
	allBucketIDsToWrite := make(map[uint16][]int64)
	allSerializedValuesToWrite := make(map[uint16][][]byte)
	allSerializedKeysToMerge := make(map[uint16][][]byte)
	allBucketIDsToMerge := make(map[uint16][]int64)
	allSerializedValuesToMerge := make(map[uint16][][]byte)
	allSerializedKeysToDelete := make(map[uint16][][]byte)
	allBucketIDsToDelete := make(map[uint16][]int64)

	// Go over current states in cache to get data to flush
	for stateID, serializedKeysPerState := range sc.serializedKeys {

		serializedKeysToWrite,
			bucketIDsToWrite,
			serializedValuesToWrite,
			serializedKeysToMerge,
			bucketIDsToMerge,
			serializedValuesToMerge,
			serializedKeysToDelete,
			bucketIDsToDelete := sc.cache[stateID].GetSimpleStateFlushData(
			sc.dedupedKeys,
			serializedKeysPerState,
			sc.bucketIDs,
		)

		if len(serializedKeysToWrite) > 0 {
			allSerializedKeysToWrite[stateID] = serializedKeysToWrite
			allBucketIDsToWrite[stateID] = bucketIDsToWrite
			allSerializedValuesToWrite[stateID] = serializedValuesToWrite
		}
		if len(serializedKeysToMerge) > 0 {
			allSerializedKeysToMerge[stateID] = serializedKeysToMerge
			allBucketIDsToMerge[stateID] = bucketIDsToMerge
			allSerializedValuesToMerge[stateID] = serializedValuesToMerge
		}
		if len(serializedKeysToDelete) > 0 {
			allSerializedKeysToDelete[stateID] = serializedKeysToDelete
			allBucketIDsToDelete[stateID] = bucketIDsToDelete
		}
	}

	// Flush: Overwrite state to StateService
	if len(allSerializedKeysToWrite) > 0 {
		sc.stateService.SetManyMultiState(
			allSerializedKeysToWrite,
			allSerializedValuesToWrite,
			allBucketIDsToWrite,
		)
	}

	// Flush: Merge write state to StateService
	if len(allSerializedKeysToMerge) > 0 {
		sc.stateService.MergeManyMultiState(
			allSerializedKeysToMerge,
			allSerializedValuesToMerge,
			allBucketIDsToMerge,
		)
	}

	// Flush: Delete state from StateService
	if len(allSerializedKeysToDelete) > 0 {
		sc.stateService.DeleteMany(
			allSerializedKeysToDelete,
			allBucketIDsToDelete,
		)
	}

	// After successful flush, mark entries clean so they don't get reflushed
	// Keep entries in cache for next batch
	for stateID := range sc.serializedKeys {
		for _, key := range sc.dedupedKeys {
			stateVal, ok := sc.cache[stateID].GetSimpleState(key).(stateType.StateType)
			if !ok {
				log.Fatalf("failed to inspect simple state for key cleanup")
			}
			if stateVal.IsDeleted() {
				sc.cache[stateID].DeleteSimpleState(key)
				continue
			}
			sc.cache[stateID].MarkClean(key)
		}
		sc.cache[stateID].EvictIfNeeded()
	}

	// Return the number of flushed keys
	numOverwrite := 0
	numMerge := 0
	numDelete := 0
	for _, keys := range allSerializedKeysToWrite {
		numOverwrite += len(keys)
	}
	for _, keys := range allSerializedKeysToMerge {
		numMerge += len(keys)
	}
	for _, keys := range allSerializedKeysToDelete {
		numDelete += len(keys)
	}
	return numOverwrite, numMerge, numDelete
}

// Flush local cache to the state service. Flush must be called after Fetch
// since serializedKeys and dedupedKeys are dependent on Fetch. Return the
// number of flushed keys: (i) overwrite, (ii) merge, and (iii) delete.
func (sc *StateClient[K]) FlushSimpleState() (int, int, int) {
	if sc.stateClientType == WindowStateClient {
		log.Fatalln("For window state client, use FlushWindowState()")
	}
	if activeCtx := sc.activeSimpleContext(); activeCtx != nil {
		defer sc.clearActiveSimpleContext(activeCtx)
		if sc.stateCacheMode == StateCacheModeCrossBatch {
			return sc.flushSimpleStateCrossBatchFromContext(activeCtx)
		}
		return sc.flushSimpleStateBatchModeFromContext(activeCtx)
	}

	// Branch based on cache mode
	if sc.stateCacheMode == StateCacheModeCrossBatch {
		return sc.flushSimpleStateCrossBatch()
	}

	// Batch mode: existing behavior
	// Prepare serialized data for data service APIs. We group all requests
	// into 3 types: overwrite, merge, and delete
	allSerializedKeysToWrite := make(map[uint16][][]byte)
	allBucketIDsToWrite := make(map[uint16][]int64)
	allSerializedValuesToWrite := make(map[uint16][][]byte)
	allSerializedKeysToMerge := make(map[uint16][][]byte)
	allBucketIDsToMerge := make(map[uint16][]int64)
	allSerializedValuesToMerge := make(map[uint16][][]byte)
	allSerializedKeysToDelete := make(map[uint16][][]byte)
	allBucketIDsToDelete := make(map[uint16][]int64)

	// Go over current states in cache to get data to flush
	for stateID, serializedKeysPerState := range sc.serializedKeys {

		serializedKeysToWrite,
			bucketIDsToWrite,
			serializedValuesToWrite,
			serializedKeysToMerge,
			bucketIDsToMerge,
			serializedValuesToMerge,
			serializedKeysToDelete,
			bucketIDsToDelete := sc.cache[stateID].GetSimpleStateFlushData(
			sc.dedupedKeys,
			serializedKeysPerState,
			sc.bucketIDs,
		)

		if len(serializedKeysToWrite) > 0 {
			allSerializedKeysToWrite[stateID] = serializedKeysToWrite
			allBucketIDsToWrite[stateID] = bucketIDsToWrite
			allSerializedValuesToWrite[stateID] = serializedValuesToWrite
		}
		if len(serializedKeysToMerge) > 0 {
			allSerializedKeysToMerge[stateID] = serializedKeysToMerge
			allBucketIDsToMerge[stateID] = bucketIDsToMerge
			allSerializedValuesToMerge[stateID] = serializedValuesToMerge
		}
		if len(serializedKeysToDelete) > 0 {
			allSerializedKeysToDelete[stateID] = serializedKeysToDelete
			allBucketIDsToDelete[stateID] = bucketIDsToDelete
		}
	}

	// Flush: Overwrite state to StateService
	if len(allSerializedKeysToWrite) > 0 {
		sc.stateService.SetManyMultiState(
			allSerializedKeysToWrite,
			allSerializedValuesToWrite,
			allBucketIDsToWrite,
		)
	}

	// Flush: Merge write state to StateService
	if len(allSerializedKeysToMerge) > 0 {
		sc.stateService.MergeManyMultiState(
			allSerializedKeysToMerge,
			allSerializedValuesToMerge,
			allBucketIDsToMerge,
		)
	}

	// Flush: Delete state from StateService
	if len(allSerializedKeysToDelete) > 0 {
		sc.stateService.DeleteMany(
			allSerializedKeysToDelete,
			allBucketIDsToDelete,
		)
	}

	// Return the number of flushed keys
	numOverwrite := 0
	numMerge := 0
	numDelete := 0
	for _, keys := range allSerializedKeysToWrite {
		numOverwrite += len(keys)
	}
	for _, keys := range allSerializedKeysToMerge {
		numMerge += len(keys)
	}
	for _, keys := range allSerializedKeysToDelete {
		numDelete += len(keys)
	}
	return numOverwrite, numMerge, numDelete
}

func (sc *StateClient[K]) flushSimpleStateBatchModeFromContext(
	ctx *simpleBatchContext[K],
) (int, int, int) {
	allSerializedKeysToWrite := make(map[uint16][][]byte)
	allBucketIDsToWrite := make(map[uint16][]int64)
	allSerializedValuesToWrite := make(map[uint16][][]byte)
	allSerializedKeysToMerge := make(map[uint16][][]byte)
	allBucketIDsToMerge := make(map[uint16][]int64)
	allSerializedValuesToMerge := make(map[uint16][][]byte)
	allSerializedKeysToDelete := make(map[uint16][][]byte)
	allBucketIDsToDelete := make(map[uint16][]int64)

	for stateID, serializedKeysPerState := range ctx.serializedKeys {
		serializedKeysToWrite,
			bucketIDsToWrite,
			serializedValuesToWrite,
			serializedKeysToMerge,
			bucketIDsToMerge,
			serializedValuesToMerge,
			serializedKeysToDelete,
			bucketIDsToDelete := sc.cache[stateID].GetSimpleStateFlushData(
			ctx.dedupedKeys,
			serializedKeysPerState,
			ctx.bucketIDs,
		)

		if len(serializedKeysToWrite) > 0 {
			allSerializedKeysToWrite[stateID] = serializedKeysToWrite
			allBucketIDsToWrite[stateID] = bucketIDsToWrite
			allSerializedValuesToWrite[stateID] = serializedValuesToWrite
		}
		if len(serializedKeysToMerge) > 0 {
			allSerializedKeysToMerge[stateID] = serializedKeysToMerge
			allBucketIDsToMerge[stateID] = bucketIDsToMerge
			allSerializedValuesToMerge[stateID] = serializedValuesToMerge
		}
		if len(serializedKeysToDelete) > 0 {
			allSerializedKeysToDelete[stateID] = serializedKeysToDelete
			allBucketIDsToDelete[stateID] = bucketIDsToDelete
		}
	}

	if len(allSerializedKeysToWrite) > 0 {
		sc.stateService.SetManyMultiState(
			allSerializedKeysToWrite,
			allSerializedValuesToWrite,
			allBucketIDsToWrite,
		)
	}
	if len(allSerializedKeysToMerge) > 0 {
		sc.stateService.MergeManyMultiState(
			allSerializedKeysToMerge,
			allSerializedValuesToMerge,
			allBucketIDsToMerge,
		)
	}
	if len(allSerializedKeysToDelete) > 0 {
		sc.stateService.DeleteMany(
			allSerializedKeysToDelete,
			allBucketIDsToDelete,
		)
	}

	numOverwrite := 0
	numMerge := 0
	numDelete := 0
	for _, keys := range allSerializedKeysToWrite {
		numOverwrite += len(keys)
	}
	for _, keys := range allSerializedKeysToMerge {
		numMerge += len(keys)
	}
	for _, keys := range allSerializedKeysToDelete {
		numDelete += len(keys)
	}
	return numOverwrite, numMerge, numDelete
}

// flushSimpleStateCrossBatchFromContext flushes current batch and retains clean cache entries.
func (sc *StateClient[K]) flushSimpleStateCrossBatchFromContext(
	ctx *simpleBatchContext[K],
) (int, int, int) {
	allSerializedKeysToWrite := make(map[uint16][][]byte)
	allBucketIDsToWrite := make(map[uint16][]int64)
	allSerializedValuesToWrite := make(map[uint16][][]byte)
	allSerializedKeysToMerge := make(map[uint16][][]byte)
	allBucketIDsToMerge := make(map[uint16][]int64)
	allSerializedValuesToMerge := make(map[uint16][][]byte)
	allSerializedKeysToDelete := make(map[uint16][][]byte)
	allBucketIDsToDelete := make(map[uint16][]int64)

	for stateID, serializedKeysPerState := range ctx.serializedKeys {
		serializedKeysToWrite,
			bucketIDsToWrite,
			serializedValuesToWrite,
			serializedKeysToMerge,
			bucketIDsToMerge,
			serializedValuesToMerge,
			serializedKeysToDelete,
			bucketIDsToDelete := sc.cache[stateID].GetSimpleStateFlushData(
			ctx.dedupedKeys,
			serializedKeysPerState,
			ctx.bucketIDs,
		)

		if len(serializedKeysToWrite) > 0 {
			allSerializedKeysToWrite[stateID] = serializedKeysToWrite
			allBucketIDsToWrite[stateID] = bucketIDsToWrite
			allSerializedValuesToWrite[stateID] = serializedValuesToWrite
		}
		if len(serializedKeysToMerge) > 0 {
			allSerializedKeysToMerge[stateID] = serializedKeysToMerge
			allBucketIDsToMerge[stateID] = bucketIDsToMerge
			allSerializedValuesToMerge[stateID] = serializedValuesToMerge
		}
		if len(serializedKeysToDelete) > 0 {
			allSerializedKeysToDelete[stateID] = serializedKeysToDelete
			allBucketIDsToDelete[stateID] = bucketIDsToDelete
		}
	}

	if len(allSerializedKeysToWrite) > 0 {
		sc.stateService.SetManyMultiState(
			allSerializedKeysToWrite,
			allSerializedValuesToWrite,
			allBucketIDsToWrite,
		)
	}
	if len(allSerializedKeysToMerge) > 0 {
		sc.stateService.MergeManyMultiState(
			allSerializedKeysToMerge,
			allSerializedValuesToMerge,
			allBucketIDsToMerge,
		)
	}
	if len(allSerializedKeysToDelete) > 0 {
		sc.stateService.DeleteMany(
			allSerializedKeysToDelete,
			allBucketIDsToDelete,
		)
	}

	for _, stateID := range ctx.stateIDs {
		for _, key := range ctx.dedupedKeys {
			stateVal, ok := sc.cache[stateID].GetSimpleState(key).(stateType.StateType)
			if !ok {
				log.Fatalf("failed to inspect simple state for key cleanup")
			}
			if stateVal.IsDeleted() {
				sc.cache[stateID].DeleteSimpleState(key)
				continue
			}
			sc.cache[stateID].MarkClean(key)
		}
		sc.cache[stateID].EvictIfNeeded()
	}

	numOverwrite := 0
	numMerge := 0
	numDelete := 0
	for _, keys := range allSerializedKeysToWrite {
		numOverwrite += len(keys)
	}
	for _, keys := range allSerializedKeysToMerge {
		numMerge += len(keys)
	}
	for _, keys := range allSerializedKeysToDelete {
		numDelete += len(keys)
	}
	return numOverwrite, numMerge, numDelete
}

// flushWindowStateCrossBatch implements cross-batch flush for window state.
// It marks entries clean after flushing but keeps them in cache for next batch.
func (sc *StateClient[K]) flushWindowStateCrossBatch() (int, int, int) {
	// Prepare serialized data for data service APIs. We group all requests
	// into 3 types: overwrite, merge, and delete
	allSerializedKeysToWrite := make(map[uint16][][]byte)
	allBucketIDsToWrite := make(map[uint16][]int64)
	allSerializedValuesToWrite := make(map[uint16][][]byte)
	allSerializedKeysToMerge := make(map[uint16][][]byte)
	allBucketIDsToMerge := make(map[uint16][]int64)
	allSerializedValuesToMerge := make(map[uint16][][]byte)
	allSerializedKeysToDelete := make(map[uint16][][]byte)
	allBucketIDsToDelete := make(map[uint16][]int64)

	// Go over current states in cache to get data to flush
	for stateID, serializedKeysPerState := range sc.serializedKeys {

		serializedKeysToWrite,
			bucketIDsToWrite,
			serializedValuesToWrite,
			serializedKeysToMerge,
			bucketIDsToMerge,
			serializedValuesToMerge,
			serializedKeysToDelete,
			bucketIDsToDelete := sc.cache[stateID].GetWindowStateFlushData(
			sc.dedupedKeys,
			sc.dedupedWindowStartTimes,
			serializedKeysPerState,
			sc.bucketIDs,
		)

		if len(serializedKeysToWrite) > 0 {
			allSerializedKeysToWrite[stateID] = serializedKeysToWrite
			allBucketIDsToWrite[stateID] = bucketIDsToWrite
			allSerializedValuesToWrite[stateID] = serializedValuesToWrite
		}
		if len(serializedKeysToMerge) > 0 {
			allSerializedKeysToMerge[stateID] = serializedKeysToMerge
			allBucketIDsToMerge[stateID] = bucketIDsToMerge
			allSerializedValuesToMerge[stateID] = serializedValuesToMerge
		}
		if len(serializedKeysToDelete) > 0 {
			allSerializedKeysToDelete[stateID] = serializedKeysToDelete
			allBucketIDsToDelete[stateID] = bucketIDsToDelete
		}
	}

	// Flush: Write state to StateService
	if len(allSerializedKeysToWrite) > 0 {
		sc.stateService.SetManyMultiState(
			allSerializedKeysToWrite,
			allSerializedValuesToWrite,
			allBucketIDsToWrite,
		)
	}

	// Flush: Merge write state to StateService
	if len(allSerializedKeysToMerge) > 0 {
		sc.stateService.MergeManyMultiState(
			allSerializedKeysToMerge,
			allSerializedValuesToMerge,
			allBucketIDsToMerge,
		)
	}

	// Flush: Delete state from StateService
	if len(allSerializedKeysToDelete) > 0 {
		sc.stateService.DeleteMany(
			allSerializedKeysToDelete,
			allBucketIDsToDelete,
		)
	}

	// After successful flush, mark retained entries clean and evict deletions so
	// next-batch cache hits observe the same semantics as simple state.
	for stateID := range sc.serializedKeys {
		for i, key := range sc.dedupedKeys {
			windowStart := sc.dedupedWindowStartTimes[i]
			if !sc.cache[stateID].HasWindowState(key, windowStart) {
				continue
			}
			stateVal, ok := sc.cache[stateID].GetWindowState(key, windowStart).(stateType.StateType)
			if !ok {
				log.Fatalf("failed to inspect window state for cleanup")
			}
			if stateVal.IsDeleted() {
				sc.cache[stateID].DeleteWindowState(key, windowStart)
				continue
			}
			sc.cache[stateID].MarkWindowStateClean(key, windowStart)
		}
		sc.cache[stateID].EvictIfNeeded()
	}

	// Return the number of flushed key+window pairs
	numOverwrite := 0
	for _, keys := range allSerializedKeysToWrite {
		numOverwrite += len(keys)
	}
	numMerge := 0
	for _, keys := range allSerializedKeysToMerge {
		numMerge += len(keys)
	}
	numDelete := 0
	for _, keys := range allSerializedKeysToDelete {
		numDelete += len(keys)
	}
	return numOverwrite, numMerge, numDelete
}

// Get the state from the local cache
func (sc *StateClient[K]) GetSimpleState(stateID uint16, key K) any {
	stateCache, ok := sc.cache[stateID]
	if !ok {
		log.Fatalf("state ID %d not registered in state client", stateID)
	}
	if stateCache.IsUnset() {
		log.Fatalf(
			"state ID cache %d is unset - Fetch is not called properly",
			stateID,
		)
	}

	return stateCache.GetSimpleState(key)
}

// FetchDirectSimpleState bypasses StateClient cache and reads one state value
// directly from StateService.
func FetchDirectSimpleState[T stateType.StateType, K comparable](
	sc *StateClient[K],
	key K,
	stateID uint16,
) T {
	if sc.stateClientType == WindowStateClient {
		log.Fatalln("For window state client, use FetchDirectWindowState()")
	}

	sc.validateStateIDs([]uint16{stateID})

	serializedKey, _ := sc.encodeSimpleKey(key, stateID)
	serializedValue := sc.stateService.GetOne(serializedKey)

	var stateVal T
	stateVal = stateVal.New().(T)
	if len(serializedValue) > 0 {
		stateVal.Deserialize(stateVal.GetTupleDecoder(), serializedValue)
	}

	return stateVal
}

// FlushDirectSimpleState bypasses StateClient cache and writes one state value
// directly to StateService.
func FlushDirectSimpleState[T stateType.StateType, K comparable](
	sc *StateClient[K],
	key K,
	stateID uint16,
	stateVal T,
) {
	if sc.stateClientType == WindowStateClient {
		log.Fatalln("For window state client, use FlushDirectWindowState()")
	}

	sc.validateStateIDs([]uint16{stateID})

	serializedKey, _ := sc.encodeSimpleKey(key, stateID)

	if !stateVal.HasValue() {
		return
	}
	if stateVal.IsDeleted() {
		sc.stateService.DeleteOne(serializedKey)
		return
	}
	if stateVal.IsUpdated() ||
		(!sc.allowIncrementalSerialization && stateVal.IsAppended()) {
		serializedValue := stateVal.Serialize(
			stateVal.GetTupleSizer(),
			stateVal.GetTupleEncoder(),
		)
		sc.stateService.SetOne(serializedKey, serializedValue)
		return
	}
	if stateVal.IsAppended() {
		serializedValue := stateVal.SerializeInc(
			stateVal.GetTupleSizer(),
			stateVal.GetTupleEncoder(),
		)
		sc.stateService.MergeOne(serializedKey, serializedValue)
	}
}

/******************************************************************************
						StateClient APIs for Window State
******************************************************************************/

// Fetch window state from StateService to memory cache for specified state IDs
// 1. Serialize requested keys
// 2. Request StateSerive
// 3. Deserialize obtained values
// 4. Update local StateClient cache
// Return the number of fetched keys - same user key with multiple states are
// counted multiple times, also include multiple windows per key. If key not
// found in state service, it is counted as fetched as well since it is set to
// empty state in cache.
func (sc *StateClient[K]) FetchWindowState(
	keys []K,
	timestamps []int64,
	stateIDs []uint16,
) int {
	return sc.PrepareWindowStateBatch(keys, timestamps, stateIDs, 0)
}

func (sc *StateClient[K]) flushWindowStateBatchModeFromContext(
	ctx *windowBatchContext[K],
) (int, int, int) {
	allSerializedKeysToWrite := make(map[uint16][][]byte)
	allBucketIDsToWrite := make(map[uint16][]int64)
	allSerializedValuesToWrite := make(map[uint16][][]byte)
	allSerializedKeysToMerge := make(map[uint16][][]byte)
	allBucketIDsToMerge := make(map[uint16][]int64)
	allSerializedValuesToMerge := make(map[uint16][][]byte)
	allSerializedKeysToDelete := make(map[uint16][][]byte)
	allBucketIDsToDelete := make(map[uint16][]int64)

	for stateID, serializedKeysPerState := range ctx.serializedKeys {
		serializedKeysToWrite,
			bucketIDsToWrite,
			serializedValuesToWrite,
			serializedKeysToMerge,
			bucketIDsToMerge,
			serializedValuesToMerge,
			serializedKeysToDelete,
			bucketIDsToDelete := sc.cache[stateID].GetWindowStateFlushData(
			ctx.dedupedKeys,
			ctx.dedupedWindowStartTimes,
			serializedKeysPerState,
			ctx.bucketIDs,
		)

		if len(serializedKeysToWrite) > 0 {
			allSerializedKeysToWrite[stateID] = serializedKeysToWrite
			allBucketIDsToWrite[stateID] = bucketIDsToWrite
			allSerializedValuesToWrite[stateID] = serializedValuesToWrite
		}
		if len(serializedKeysToMerge) > 0 {
			allSerializedKeysToMerge[stateID] = serializedKeysToMerge
			allBucketIDsToMerge[stateID] = bucketIDsToMerge
			allSerializedValuesToMerge[stateID] = serializedValuesToMerge
		}
		if len(serializedKeysToDelete) > 0 {
			allSerializedKeysToDelete[stateID] = serializedKeysToDelete
			allBucketIDsToDelete[stateID] = bucketIDsToDelete
		}
	}

	if len(allSerializedKeysToWrite) > 0 {
		sc.stateService.SetManyMultiState(allSerializedKeysToWrite, allSerializedValuesToWrite, allBucketIDsToWrite)
	}
	if len(allSerializedKeysToMerge) > 0 {
		sc.stateService.MergeManyMultiState(allSerializedKeysToMerge, allSerializedValuesToMerge, allBucketIDsToMerge)
	}
	if len(allSerializedKeysToDelete) > 0 {
		sc.stateService.DeleteMany(allSerializedKeysToDelete, allBucketIDsToDelete)
	}

	numOverwrite := 0
	numMerge := 0
	numDelete := 0
	for _, keys := range allSerializedKeysToWrite {
		numOverwrite += len(keys)
	}
	for _, keys := range allSerializedKeysToMerge {
		numMerge += len(keys)
	}
	for _, keys := range allSerializedKeysToDelete {
		numDelete += len(keys)
	}
	return numOverwrite, numMerge, numDelete
}

// flushWindowStateCrossBatchFromContext flushes current batch and retains clean windows.
func (sc *StateClient[K]) flushWindowStateCrossBatchFromContext(
	ctx *windowBatchContext[K],
) (int, int, int) {
	allSerializedKeysToWrite := make(map[uint16][][]byte)
	allBucketIDsToWrite := make(map[uint16][]int64)
	allSerializedValuesToWrite := make(map[uint16][][]byte)
	allSerializedKeysToMerge := make(map[uint16][][]byte)
	allBucketIDsToMerge := make(map[uint16][]int64)
	allSerializedValuesToMerge := make(map[uint16][][]byte)
	allSerializedKeysToDelete := make(map[uint16][][]byte)
	allBucketIDsToDelete := make(map[uint16][]int64)

	for stateID, serializedKeysPerState := range ctx.serializedKeys {
		serializedKeysToWrite,
			bucketIDsToWrite,
			serializedValuesToWrite,
			serializedKeysToMerge,
			bucketIDsToMerge,
			serializedValuesToMerge,
			serializedKeysToDelete,
			bucketIDsToDelete := sc.cache[stateID].GetWindowStateFlushData(
			ctx.dedupedKeys,
			ctx.dedupedWindowStartTimes,
			serializedKeysPerState,
			ctx.bucketIDs,
		)

		if len(serializedKeysToWrite) > 0 {
			allSerializedKeysToWrite[stateID] = serializedKeysToWrite
			allBucketIDsToWrite[stateID] = bucketIDsToWrite
			allSerializedValuesToWrite[stateID] = serializedValuesToWrite
		}
		if len(serializedKeysToMerge) > 0 {
			allSerializedKeysToMerge[stateID] = serializedKeysToMerge
			allBucketIDsToMerge[stateID] = bucketIDsToMerge
			allSerializedValuesToMerge[stateID] = serializedValuesToMerge
		}
		if len(serializedKeysToDelete) > 0 {
			allSerializedKeysToDelete[stateID] = serializedKeysToDelete
			allBucketIDsToDelete[stateID] = bucketIDsToDelete
		}
	}

	if len(allSerializedKeysToWrite) > 0 {
		sc.stateService.SetManyMultiState(allSerializedKeysToWrite, allSerializedValuesToWrite, allBucketIDsToWrite)
	}
	if len(allSerializedKeysToMerge) > 0 {
		sc.stateService.MergeManyMultiState(allSerializedKeysToMerge, allSerializedValuesToMerge, allBucketIDsToMerge)
	}
	if len(allSerializedKeysToDelete) > 0 {
		sc.stateService.DeleteMany(allSerializedKeysToDelete, allBucketIDsToDelete)
	}

	for _, stateID := range ctx.stateIDs {
		for i, key := range ctx.dedupedKeys {
			windowStart := ctx.dedupedWindowStartTimes[i]
			stateVal, ok := sc.cache[stateID].GetWindowState(key, windowStart).(stateType.StateType)
			if !ok {
				log.Fatalf("failed to inspect window state for cleanup")
			}
			if stateVal.IsDeleted() {
				sc.cache[stateID].DeleteWindowState(key, windowStart)
				continue
			}
			sc.cache[stateID].MarkWindowStateClean(key, windowStart)
		}
		sc.cache[stateID].EvictIfNeeded()
	}

	numOverwrite := 0
	numMerge := 0
	numDelete := 0
	for _, keys := range allSerializedKeysToWrite {
		numOverwrite += len(keys)
	}
	for _, keys := range allSerializedKeysToMerge {
		numMerge += len(keys)
	}
	for _, keys := range allSerializedKeysToDelete {
		numDelete += len(keys)
	}
	return numOverwrite, numMerge, numDelete
}

func (sc *StateClient[K]) DeleteAllAndFlushFromWindowContext(
	ctx *windowBatchContext[K],
) {
	allBucketIDsToDelete := make(map[uint16][]int64)
	for stateID := range ctx.serializedKeys {
		allBucketIDsToDelete[stateID] = ctx.bucketIDs
	}
	sc.stateService.DeleteMany(ctx.serializedKeys, allBucketIDsToDelete)
	for _, stateID := range ctx.stateIDs {
		for i, key := range ctx.dedupedKeys {
			sc.cache[stateID].DeleteWindowState(key, ctx.dedupedWindowStartTimes[i])
		}
	}
}

func (sc *StateClient[K]) DeleteManyAndFlushFromWindowContext(
	ctx *windowBatchContext[K],
	pairs map[KeyAndStartTime[K]]struct{},
) {
	allSerializedKeysToDelete := make(map[uint16][][]byte)
	allBucketIDsToDelete := make(map[uint16][]int64)
	pairsToDelete := make(map[KeyAndStartTime[K]]struct{}, len(pairs))
	for pair := range pairs {
		pairsToDelete[pair] = struct{}{}
	}

	for i, key := range ctx.dedupedKeys {
		startTime := ctx.dedupedWindowStartTimes[i]
		pair := KeyAndStartTime[K]{Key: key, StartTime: startTime}
		if _, ok := pairsToDelete[pair]; !ok {
			continue
		}
		for stateID, serializedKeysPerState := range ctx.serializedKeys {
			allSerializedKeysToDelete[stateID] = append(allSerializedKeysToDelete[stateID], serializedKeysPerState[i])
			allBucketIDsToDelete[stateID] = append(allBucketIDsToDelete[stateID], ctx.bucketIDs[i])
			sc.cache[stateID].DeleteWindowState(key, startTime)
		}
		delete(pairsToDelete, pair)
	}

	if len(pairsToDelete) != 0 {
		log.Fatalf("DeleteManyAndFlush: Not all pairs to be deleted exists from the previous Fetch().")
	}
	sc.stateService.DeleteMany(allSerializedKeysToDelete, allBucketIDsToDelete)
}

// Flush local cache to the state service. Flush must be called after Fetch
// since serializedKeys, dedupedKeys, and dedupedWindowStartTimes are
// dependent on Fetch. Return the number of flushed keys: (i) overwrite, (ii)
// merge, and (iii) delete.
func (sc *StateClient[K]) FlushWindowState() (int, int, int) {
	if sc.stateClientType == SimpleStateClient {
		log.Fatalln("For Simple state client, use FlushSimpleState()")
	}
	if activeCtx := sc.activeWindowContext(); activeCtx != nil {
		defer sc.clearActiveWindowContext(activeCtx)
		if sc.stateCacheMode == StateCacheModeCrossBatch {
			return sc.flushWindowStateCrossBatchFromContext(activeCtx)
		}
		return sc.flushWindowStateBatchModeFromContext(activeCtx)
	}

	// Branch based on cache mode
	if sc.stateCacheMode == StateCacheModeCrossBatch {
		return sc.flushWindowStateCrossBatch()
	}

	// Batch mode: existing behavior
	// Prepare serialized data for data service APIs. We group all requests
	// into 3 types: overwrite, merge, and delete
	allSerializedKeysToWrite := make(map[uint16][][]byte)
	allBucketIDsToWrite := make(map[uint16][]int64)
	allSerializedValuesToWrite := make(map[uint16][][]byte)
	allSerializedKeysToMerge := make(map[uint16][][]byte)
	allBucketIDsToMerge := make(map[uint16][]int64)
	allSerializedValuesToMerge := make(map[uint16][][]byte)
	allSerializedKeysToDelete := make(map[uint16][][]byte)
	allBucketIDsToDelete := make(map[uint16][]int64)

	// Go over current states in cache to get data to flush
	for stateID, serializedKeysPerState := range sc.serializedKeys {

		serializedKeysToWrite,
			bucketIDsToWrite,
			serializedValuesToWrite,
			serializedKeysToMerge,
			bucketIDsToMerge,
			serializedValuesToMerge,
			serializedKeysToDelete,
			bucketIDsToDelete := sc.cache[stateID].GetWindowStateFlushData(
			sc.dedupedKeys,
			sc.dedupedWindowStartTimes,
			serializedKeysPerState,
			sc.bucketIDs,
		)

		if len(serializedKeysToWrite) > 0 {
			allSerializedKeysToWrite[stateID] = serializedKeysToWrite
			allBucketIDsToWrite[stateID] = bucketIDsToWrite
			allSerializedValuesToWrite[stateID] = serializedValuesToWrite
		}
		if len(serializedKeysToMerge) > 0 {
			allSerializedKeysToMerge[stateID] = serializedKeysToMerge
			allBucketIDsToMerge[stateID] = bucketIDsToMerge
			allSerializedValuesToMerge[stateID] = serializedValuesToMerge
		}
		if len(serializedKeysToDelete) > 0 {
			allSerializedKeysToDelete[stateID] = serializedKeysToDelete
			allBucketIDsToDelete[stateID] = bucketIDsToDelete
		}
	}

	// Flush: Write state to StateService
	if len(allSerializedKeysToWrite) > 0 {
		sc.stateService.SetManyMultiState(
			allSerializedKeysToWrite,
			allSerializedValuesToWrite,
			allBucketIDsToWrite,
		)
	}

	// Flush: Merge write state to StateService
	if len(allSerializedKeysToMerge) > 0 {
		sc.stateService.MergeManyMultiState(
			allSerializedKeysToMerge,
			allSerializedValuesToMerge,
			allBucketIDsToMerge,
		)
	}

	// Flush: Delete state from StateService
	if len(allSerializedKeysToDelete) > 0 {
		sc.stateService.DeleteMany(
			allSerializedKeysToDelete,
			allBucketIDsToDelete,
		)
	}

	// Return the number of flushed keys
	numOverwrite := 0
	numMerge := 0
	numDelete := 0
	for _, keys := range allSerializedKeysToWrite {
		numOverwrite += len(keys)
	}
	for _, keys := range allSerializedKeysToMerge {
		numMerge += len(keys)
	}
	for _, keys := range allSerializedKeysToDelete {
		numDelete += len(keys)
	}
	return numOverwrite, numMerge, numDelete
}

// Get the state from the local cache
func (sc *StateClient[K]) GetWindowState(
	stateID uint16,
	key K,
	timestamp int64,
) any {
	stateCache, ok := sc.cache[stateID]
	if !ok {
		log.Fatalf("state ID %d not registered in state client", stateID)
	}
	if stateCache.IsUnset() {
		log.Fatalf(
			"state ID cache %d is unset - Fetch is not called properly",
			stateID,
		)
	}

	return stateCache.GetWindowState(key, timestamp)
}

// Delete all the fetched windows and flush the deletions to state service
// DeleteAllAndFlush() must be called after Fetch. We kept the serialized
// formatted keys from Fetch to avoid duplicate serialization
func (sc *StateClient[K]) DeleteAllAndFlush() {
	if activeCtx := sc.activeWindowContext(); activeCtx != nil {
		defer sc.clearActiveWindowContext(activeCtx)
		sc.DeleteAllAndFlushFromWindowContext(activeCtx)
		return
	}
	allBucketIDsToDelete := make(map[uint16][]int64)
	for stateID := range sc.serializedKeys {
		allBucketIDsToDelete[stateID] = sc.bucketIDs
	}
	sc.stateService.DeleteMany(sc.serializedKeys, allBucketIDsToDelete)
}

// Delete the specific window panes for sliding windows. The input keys and
// timestamps pairs should exists in the previous Fetch() call.
func (sc *StateClient[K]) DeleteManyAndFlush(
	pairs map[KeyAndStartTime[K]]struct{},
) {
	if activeCtx := sc.activeWindowContext(); activeCtx != nil {
		defer sc.clearActiveWindowContext(activeCtx)
		sc.DeleteManyAndFlushFromWindowContext(activeCtx, pairs)
		return
	}
	// Identify the affected serialized keys and their corresponding bucket IDs
	allSerializedKeysToDelete := make(map[uint16][][]byte)
	allBucketIDsToDelete := make(map[uint16][]int64)

	for i, key := range sc.dedupedKeys {
		startTime := sc.dedupedWindowStartTimes[i]
		pair := KeyAndStartTime[K]{Key: key, StartTime: startTime}
		_, ok := pairs[pair]

		// This key/startTime pair should be deleted. Delete all corresponding
		// states if multi-state exists
		if ok {
			for stateID, serializedKeysPerState := range sc.serializedKeys {
				allSerializedKeysToDelete[stateID] = append(
					allSerializedKeysToDelete[stateID],
					serializedKeysPerState[i],
				)
				allBucketIDsToDelete[stateID] = append(
					allBucketIDsToDelete[stateID],
					sc.bucketIDs[i],
				)
			}
			delete(pairs, pair)
		}
	}

	// If not all the pairs were found, throw an error
	if len(pairs) != 0 {
		log.Fatalf(
			"DeleteManyAndFlush: Not all pairs to be deleted exists from the previous Fetch().",
		)
	}

	// Request StateService: delete state values
	sc.stateService.DeleteMany(allSerializedKeysToDelete, allBucketIDsToDelete)
}

// FetchDirectWindowState bypasses StateClient cache and reads one window state
// value directly from StateService.
func FetchDirectWindowState[T stateType.StateType, K comparable](sc *StateClient[K], key K, windowStartTime int64, stateID uint16) T {
	if sc.stateClientType == SimpleStateClient {
		log.Fatalln("For simple state client, use FetchDirectSimpleState()")
	}

	sc.validateStateIDs([]uint16{stateID})

	// Encode key with window start time
	serializedKey, _ := sc.encodeWindowKey(key, windowStartTime, stateID)
	// Read directly from Pebble
	serializedValue := sc.stateService.GetOne(serializedKey)

	// Deserialize into a temp state object
	var stateVal T
	stateVal = stateVal.New().(T)
	if len(serializedValue) > 0 {
		stateVal.Deserialize(stateVal.GetTupleDecoder(), serializedValue)
	}

	return stateVal
}

// FlushDirectWindowState bypasses StateClient cache and writes one window state
// value directly to StateService.
func FlushDirectWindowState[T stateType.StateType, K comparable](sc *StateClient[K], key K, windowStartTime int64, stateID uint16, stateVal T) {
	if sc.stateClientType == SimpleStateClient {
		log.Fatalln("For simple state client, use FlushDirectSimpleState()")
	}

	sc.validateStateIDs([]uint16{stateID})

	// Encode key with window start time
	serializedKey, _ := sc.encodeWindowKey(key, windowStartTime, stateID)

	if !stateVal.HasValue() {
		return
	}

	if stateVal.IsDeleted() {
		sc.stateService.DeleteOne(serializedKey)
		return
	}

	if stateVal.IsUpdated() || (!sc.allowIncrementalSerialization && stateVal.IsAppended()) {
		serializedValue := stateVal.Serialize(stateVal.GetTupleSizer(), stateVal.GetTupleEncoder())
		sc.stateService.SetOne(serializedKey, serializedValue)
		return
	}

	if stateVal.IsAppended() {
		serializedValue := stateVal.SerializeInc(stateVal.GetTupleSizer(), stateVal.GetTupleEncoder())
		sc.stateService.MergeOne(serializedKey, serializedValue)
	}
}

/******************************************************************************
								   Helpers APIs
******************************************************************************/

// Calculate the bucket ID given the key
func (sc *StateClient[K]) GetBucketIdx(key K) uint64 {
	ptrToKey := unsafe.Pointer(&key)
	serializedKey := make([]byte, sc.keySizer(ptrToKey))
	sc.keyEncoder(ptrToKey, serializedKey)
	return sc.keyHashFunc.Hash(serializedKey) % uint64(sc.numBuckets)
}

/******************************************************************************
							    APIs for testing
******************************************************************************/

func (sc *StateClient[K]) StateCacheIsUnset(stateID uint16) bool {
	stateCache, ok := sc.cache[stateID]
	if !ok {
		log.Fatalf("state ID %d not registered in state client", stateID)
	}
	return stateCache.IsUnset()
}
