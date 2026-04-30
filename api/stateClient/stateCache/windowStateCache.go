package stateCache

import (
	"log"
	"strings"

	"github.com/CS-551/HoloStream/api/stateClient/stateType"
)

type WindowStateCache[K comparable, V stateType.StateType] struct {
	*StateCacheBase[V]

	cache            map[K]map[int64]V
	evictionPolicy   EvictionPolicy[WindowCacheKey[K]]
	evictionCapacity int
}

var _ StateCache[any] = (*WindowStateCache[any, stateType.StateType])(
	nil,
)

// Init at job graph construction time
func NewWindowStateCache[K comparable, V stateType.StateType]() *WindowStateCache[K, V] {
	return &WindowStateCache[K, V]{
		StateCacheBase: newStateCacheBase[V](),
	}
}

/******************************************************************************
						  Implement StateCache interface
******************************************************************************/

// Setup at runtime (task placement time) - init codec
func (s *WindowStateCache[K, V]) Setup(allowIncSerialization bool, capacity int, policy string) {
	s.StateCacheBase.setup(allowIncSerialization)
	s.evictionCapacity = capacity
	switch strings.ToLower(policy) {
	case "random":
		s.evictionPolicy = NewRandomEvictionPolicy[WindowCacheKey[K]]() // use window cache key
	case "lru":
		s.evictionPolicy = NewLRUEvictionPolicy[WindowCacheKey[K]]()
	default:
		log.Printf("Unknown cache policy '%s'", policy)
		s.evictionPolicy = NewLRUEvictionPolicy[WindowCacheKey[K]]()
	}
}

// Clear the cache
func (s *WindowStateCache[K, V]) CleanUp() {
	s.cache = nil
	if s.evictionPolicy != nil {
		s.evictionPolicy.Reset()
	}
}

// Check if the cache is unset
func (s *WindowStateCache[K, V]) IsUnset() bool {
	return s.cache == nil
}

func (s *WindowStateCache[K, V]) ConfigureSimpleEvictionPolicy(
	policy EvictionPolicy[K],
	capacity int,
) {
	_ = policy
	_ = capacity
}

func (s *WindowStateCache[K, V]) ConfigureWindowEvictionPolicy(
	policy EvictionPolicy[WindowCacheKey[K]],
	capacity int,
) {
	s.evictionPolicy = policy
	s.evictionCapacity = capacity
}

func (s *WindowStateCache[K, V]) SerializeEvictedValue(val any) []byte {
	return val.(V).Serialize(s.valueSizer, s.valueEncoder)
}

func (s *WindowStateCache[K, V]) SerializeEvictedValueInc(val any) []byte {
	return val.(V).SerializeInc(s.valueSizer, s.valueEncoder)
}

func (s *WindowStateCache[K, V]) EvictWindowIfNeeded() (WindowCacheKey[K], any, bool) {
	var emptyKey WindowCacheKey[K]
	if s.evictionPolicy == nil || s.evictionCapacity <= 0 {
		return emptyKey, nil, false
	}
	if s.evictionPolicy.Size() > s.evictionCapacity {
		windowKey, exists := s.evictionPolicy.Evict()
		if exists {
			if windows, ok := s.cache[windowKey.Key]; ok {
				val := windows[windowKey.WindowStart]
				delete(windows, windowKey.WindowStart)
				if len(windows) == 0 {
					delete(s.cache, windowKey.Key)
				}
				return windowKey, val, true
			}
		}
	}
	return emptyKey, nil, false
}

func (s *WindowStateCache[K, V]) EvictIfNeeded() (K, any, bool) { // adding return key value bool; for dirty write prevention (for stateClient flush)
	var emptyKey K // filler in case we want to return empty k-v
	evictedKey, evictedVal, ok := s.EvictWindowIfNeeded()
	if !ok {
		return emptyKey, nil, false
	}
	return evictedKey.Key, evictedVal, true
}

// Reset the cache with fetched values.
// 1. Hard reset the cache - cache is used within the scope of a batch
// 2. Deserialize the fetched values and populate the cache
func (s *WindowStateCache[K, V]) SetWindowStateCache(
	keys []K,
	timestamps []int64,
	serializedValues [][]byte,
) {
	// Hard reset the cache
	s.cache = make(map[K]map[int64]V)

	for i, key := range keys {
		stateVal := s.deserializeValue(serializedValues[i])

		if windows, ok := s.cache[key]; ok {
			windows[timestamps[i]] = stateVal
		} else {
			s.cache[key] = make(map[int64]V)
			s.cache[key][timestamps[i]] = stateVal
		}
	}
}

// Identify state in the cache that needs to be flushed to StateService
// (updated since last fetch). This includes both updated states and states
// marked for deletion. Return:
// 1. Serialized keys to write to StateService
// 2. Bucket IDs of the keys to write to StateService (match to the keys above)
// 3. Serialized values to write to StateService (match to the keys above)
// 4. Serialized keys to merge to StateService
// 5. Bucket IDs of the keys to merge to StateService (match to the keys above)
// 6. Serialized values to merge to StateService (match to the keys above)
// 7. Serialized keys to be deleted from StateService
// 8. Bucket IDs of the keys to be deleted from StateService (match to the keys
// above)
func (s *WindowStateCache[K, V]) GetWindowStateFlushData(
	keys []K,
	timestamps []int64,
	serializedKeys [][]byte,
	bucketIDs []int64,
) ([][]byte, []int64, [][]byte, [][]byte, []int64, [][]byte, [][]byte, []int64) {
	if len(keys) != len(timestamps) || len(timestamps) != len(serializedKeys) {
		log.Fatalln(
			"keys, timestamps, and serializedKeys must have the same length",
		)
	}

	// Keys and values to write
	serializedKeysToWrite := make([][]byte, 0, len(keys))
	bucketIDsToWrite := make([]int64, 0, len(keys))
	serializedValuesToWrite := make([][]byte, 0, len(keys))

	// Keys and values to merge
	serializedKeysToMerge := make([][]byte, 0, len(keys))
	bucketIDsToMerge := make([]int64, 0, len(keys))
	serializedValuesToMerge := make([][]byte, 0, len(keys))

	// Keys to delete
	serializedKeysToDelete := make([][]byte, 0, len(keys))
	bucketIDsToDelete := make([]int64, 0, len(keys))

	var val V
	var serializedValue []byte
	for i, key := range keys {
		val = s.cache[key][timestamps[i]]

		if !val.HasValue() {
			// This is an empty state and hasn't been updated since fetch
			continue
		} else if val.IsDeleted() {

			// Mark this key for deletion no matter if it has been updated
			serializedKeysToDelete = append(
				serializedKeysToDelete,
				serializedKeys[i],
			)
			bucketIDsToDelete = append(
				bucketIDsToDelete,
				bucketIDs[i],
			)
		} else if val.IsUpdated() || (!s.allowIncrementalSerialization && val.IsAppended()) {

			// Serialize the full state and overwrite in 2 cases:
			// 1. State is explicitly updated
			// 2. State is appended but incremental serialization is disabled
			serializedKeysToWrite = append(
				serializedKeysToWrite,
				serializedKeys[i],
			)
			bucketIDsToWrite = append(
				bucketIDsToWrite,
				bucketIDs[i],
			)
			serializedValue = val.Serialize(
				s.valueSizer,
				s.valueEncoder,
			)
			serializedValuesToWrite = append(
				serializedValuesToWrite,
				serializedValue,
			)
		} else if val.IsAppended() {

			// Only serialize the incremental update and merge in state service
			serializedKeysToMerge = append(
				serializedKeysToMerge,
				serializedKeys[i],
			)
			bucketIDsToMerge = append(
				bucketIDsToMerge,
				bucketIDs[i],
			)
			serializedValue = val.SerializeInc(
				s.valueSizer,
				s.valueEncoder,
			)
			serializedValuesToMerge = append(
				serializedValuesToMerge,
				serializedValue,
			)
		}
	}
	return serializedKeysToWrite,
		bucketIDsToWrite,
		serializedValuesToWrite,
		serializedKeysToMerge,
		bucketIDsToMerge,
		serializedValuesToMerge,
		serializedKeysToDelete,
		bucketIDsToDelete
}

// Get the state by key and window start time. The key must be present in the
// cache even though it could be an empty state - SetWindowStateCache init an
// empty state for non-existing keys
func (s *WindowStateCache[K, V]) GetWindowState(
	key K,
	timestamp int64,
) any {
	if windows, ok := s.cache[key]; ok {
		if val, ok := windows[timestamp]; ok {
			if s.evictionPolicy != nil {
				s.evictionPolicy.OnAccess(WindowCacheKey[K]{
					Key:         key,
					WindowStart: timestamp,
				})
			}
			return val
		}
	}
	log.Fatalln(
		"[Window state cache] All requested key must exist in cache - they could be empty state",
	)
	return nil
}

func (s *WindowStateCache[K, V]) PutWindowStateFromSerialized(
	key K,
	windowStart int64,
	serializedValue []byte,
) (K, any, bool) { // added return vals
	evictedKey, evictedVal, ok := s.PutWindowStateFromSerializedAndGetWindowEviction(
		key,
		windowStart,
		serializedValue,
	)
	if !ok {
		var emptyKey K
		return emptyKey, nil, false
	}
	return evictedKey.Key, evictedVal, true
}

// Window inserts can trigger cross-batch eviction. Unlike the shared
// StateCache API, this path preserves the full (key, windowStart) compound key
// so StateClient can flush dirty evicted windows safely.
func (s *WindowStateCache[K, V]) PutWindowStateFromSerializedAndGetWindowEviction(
	key K,
	windowStart int64,
	serializedValue []byte,
) (WindowCacheKey[K], any, bool) {
	if s.cache == nil {
		s.cache = make(map[K]map[int64]V)
	}
	if _, ok := s.cache[key]; !ok {
		s.cache[key] = make(map[int64]V)
	}

	// check if window exists already
	_, exists := s.cache[key][windowStart]
	s.cache[key][windowStart] = s.deserializeValue(serializedValue)
	if s.evictionPolicy != nil {
		windowKey := WindowCacheKey[K]{Key: key, WindowStart: windowStart}
		if exists {
			s.evictionPolicy.OnAccess(windowKey)
		} else {
			s.evictionPolicy.OnInsert(windowKey) // insert window key
		}
	}
	return s.EvictWindowIfNeeded()
}

func (s *WindowStateCache[K, V]) DeleteWindowState(key K, windowStart int64) {
	if s.cache == nil {
		return
	}
	windows, ok := s.cache[key]
	if !ok {
		return
	}
	delete(windows, windowStart)
	if len(windows) == 0 {
		delete(s.cache, key)
	}
	if s.evictionPolicy != nil {
		s.evictionPolicy.OnDelete(WindowCacheKey[K]{
			Key:         key,
			WindowStart: windowStart,
		})
	}
}

func (s *WindowStateCache[K, V]) MarkWindowStateClean(key K, windowStart int64) {
	if windows, ok := s.cache[key]; ok {
		if val, ok := windows[windowStart]; ok {
			val.MarkClean()
			return
		}
	}
	log.Fatalln("MarkWindowStateClean called for missing window state")
}

/******************************************************************************
				  Dummy API implementation for SimpleStateCache
******************************************************************************/

func (s *WindowStateCache[K, V]) SetSimpleStateCache(
	keys []K,
	serializedValues [][]byte,
) {
	log.Fatalln("SetSimpleStateCache not implemented")
}

func (s *WindowStateCache[K, V]) GetSimpleStateFlushData(
	keys []K,
	serializedKeys [][]byte,
	bucketIDs []int64,
) ([][]byte, []int64, [][]byte, [][]byte, []int64, [][]byte, [][]byte, []int64) {
	log.Fatalln("GetSimpleStateFlushData not implemented")
	return nil, nil, nil, nil, nil, nil, nil, nil
}

func (s *WindowStateCache[K, V]) GetSimpleState(key K) any {
	log.Fatalln("GetSimpleState not implemented")
	return nil
}

func (s *WindowStateCache[K, V]) HasSimpleState(key K) bool {
	log.Fatalln("HasSimpleState not implemented for WindowStateCache")
	return false
}

func (s *WindowStateCache[K, V]) PutSimpleState(key K, value any) (K, any, bool) { // adding return
	log.Fatalln("PutSimpleState not implemented for WindowStateCache")
	var keyK K
	return keyK, nil, false // adding return
}

func (s *WindowStateCache[K, V]) PutSimpleStateFromSerialized(key K, serializedValue []byte) (K, any, bool) { // adding return
	log.Fatalln("PutSimpleStateFromSerialized not implemented for WindowStateCache")
	var keyK K
	return keyK, nil, false // adding return
}

func (s *WindowStateCache[K, V]) DeleteSimpleState(key K) {
	log.Fatalln("DeleteSimpleState not implemented for WindowStateCache")
}

func (s *WindowStateCache[K, V]) MarkClean(key K) {
	log.Fatalln("MarkClean not implemented for WindowStateCache")
}

func (s *WindowStateCache[K, V]) HasWindowState(key K, windowStart int64) bool {
	if s.cache == nil {
		return false
	}
	windows, ok := s.cache[key]
	if !ok {
		return false
	}
	_, exists := windows[windowStart]
	return exists
}
