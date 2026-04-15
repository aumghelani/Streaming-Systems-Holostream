package stateCache

import (
	"container/list"
	"log"
	"math/rand"
	"slices"
	"time"

	"github.com/CS-551/HoloStream/api/stateClient/stateType"
)

type SimpleStateCache[K comparable, V stateType.StateType] struct {
	*StateCacheBase[V]

	// Stores the actual key-value pairs
	cache map[K]V

	// Direct ptr to list elements for easier access
	keyHashmap map[K]*list.Element

	// Stores the keys in order of accessed times (most recent -> oldest)
	accessHistory *list.List

	evictionPolicy   EvictionPolicy[K]
	evictionCapacity int
}

var _ StateCache[any] = (*SimpleStateCache[any, stateType.StateType])(
	nil,
)

// Init at job graph construction time
func NewSimpleStateCache[K comparable, V stateType.StateType]() *SimpleStateCache[K, V] {
	rand.Seed(time.Now().UnixNano())
	return &SimpleStateCache[K, V]{
		StateCacheBase: newStateCacheBase[V](),
	}
}

// ---------------------------------------------------------------------------
// Helper functions
// ---------------------------------------------------------------------------

// initializeCache creates the underlying data structures for a new batch
func (s *SimpleStateCache[K, V]) initializeCache() {
	s.cache = make(map[K]V)
	s.keyHashmap = make(map[K]*list.Element)
	s.accessHistory = list.New()
}

// evictLRU removes the least‑recently used key from the cache
func (s *SimpleStateCache[K, V]) evictLRU(nonRemovableKeys []K) {
	if s.accessHistory == nil {
		return
	}
	lruElem := s.accessHistory.Back()
	for {
		if lruElem == nil {
			return
		}
		lruKey := lruElem.Value.(K)
		// list.Value is the key (type K)
		if slices.Contains(nonRemovableKeys, lruKey) {
			lruElem = lruElem.Prev()
		} else {
			delete(s.cache, lruKey)
			delete(s.keyHashmap, lruKey)
			s.accessHistory.Remove(lruElem)
			break
		}
	}
}

func (s *SimpleStateCache[K, V]) evictRandom(nonRemovableKeys []K) {
	if len(s.cache) == 0 {
		return
	}

	removableKeys := make([]K, 0)
	for key := range s.cache {
		if !slices.Contains(nonRemovableKeys, key) {
			removableKeys = append(removableKeys, key)
		}
	}

	if len(removableKeys) == 0 {
		return
	}

	evictKey := removableKeys[rand.Intn(len(removableKeys))]

	delete(s.cache, evictKey)
	if elem, ok := s.keyHashmap[evictKey]; ok {
		s.accessHistory.Remove(elem)
		delete(s.keyHashmap, evictKey)
	}
}

// evictOne picks one key to evict based on the configured policy.
// It's essentially evictLRU/evictRandom, but returns the evicted key and value
// so the caller can flush dirty state before it's lost.
// This is needed for cross-batch caching where evicted entries may not yet be flushed to backend.
// Ideally we should merge evictOne/evictOneLRU/evictOneRandom with evictLRU/evictRandom
// to avoid duplication, but leaving both sets as is to avoid potential regressions as
// I try and merge everyones work.
func (s *SimpleStateCache[K, V]) evictOne(nonRemovableKeys []K) (K, any, bool) {
	switch s.StateCacheBase.cachePolicy {
	case "lru":
		return s.evictOneLRU(nonRemovableKeys)
	case "random":
		return s.evictOneRandom(nonRemovableKeys)
	default:
		return s.evictOneLRU(nonRemovableKeys)
	}
}

// evictOneLRU is the "overloaded" evictLRU fucntion. It captures the
// evicted key-value pair before removal so cross-batch callers can
// write dirty state back to the backend.
func (s *SimpleStateCache[K, V]) evictOneLRU(nonRemovableKeys []K) (K, any, bool) {
	var emptyKey K
	if s.accessHistory == nil {
		return emptyKey, nil, false
	}

	lruElem := s.accessHistory.Back()

	for lruElem != nil {
		lruKey := lruElem.Value.(K)
		if slices.Contains(nonRemovableKeys, lruKey) {
			lruElem = lruElem.Prev()
		} else {
			val := s.cache[lruKey]
			delete(s.cache, lruKey)
			delete(s.keyHashmap, lruKey)
			s.accessHistory.Remove(lruElem)
			return lruKey, val, true
		}
	}
	return emptyKey, nil, false
}

// evictOneRandom has same logic as evictRandom but captures the evicted pair
// for dirty-write prevention in cross-batch mode.
func (s *SimpleStateCache[K, V]) evictOneRandom(nonRemovableKeys []K) (K, any, bool) {
	var emptyKey K
	if len(s.cache) == 0 {
		return emptyKey, nil, false
	}

	removableKeys := make([]K, 0)
	for key := range s.cache {
		if !slices.Contains(nonRemovableKeys, key) {
			removableKeys = append(removableKeys, key)
		}
	}

	if len(removableKeys) == 0 {
		return emptyKey, nil, false
	}

	evictKey := removableKeys[rand.Intn(len(removableKeys))]

	val := s.cache[evictKey]
	delete(s.cache, evictKey)
	if elem, ok := s.keyHashmap[evictKey]; ok {
		s.accessHistory.Remove(elem)
		delete(s.keyHashmap, evictKey)
	}
	return evictKey, val, true
}

/******************************************************************************
						  Implement StateCache interface
******************************************************************************/

// Setup at runtime (task placement time) - init codec
func (s *SimpleStateCache[K, V]) Setup(allowIncSerialization bool, cacheSize int64, cachePolicy string) {
	s.setup(allowIncSerialization, cacheSize, cachePolicy)
}

// Clear the cache
func (s *SimpleStateCache[K, V]) CleanUp() {
	s.cache = nil
	s.keyHashmap = nil
	s.accessHistory = nil
	if s.evictionPolicy != nil {
		s.evictionPolicy.Reset()
	}
}

// Check if the cache is unset
func (s *SimpleStateCache[K, V]) IsUnset() bool {
	return s.cache == nil
}

// SetSimpleStateCache resets the cache with the values fetched from state‑service.
func (s *SimpleStateCache[K, V]) ConfigureSimpleEvictionPolicy(
	policy EvictionPolicy[K],
	capacity int,
) {
	s.evictionPolicy = policy
	s.evictionCapacity = capacity
}

func (s *SimpleStateCache[K, V]) ConfigureWindowEvictionPolicy(
	policy EvictionPolicy[WindowCacheKey[K]],
	capacity int,
) {
	_ = policy
	_ = capacity
}

func (s *SimpleStateCache[K, V]) EvictIfNeeded() {
}

// Reset the cache with fetched values.
// 1. Hard reset the cache - cache is used within the scope of a batch
// 2. Deserialize the fetched values and populate the cache

func (s *SimpleStateCache[K, V]) SetSimpleStateCache(
	keys []K,
	serializedValues [][]byte,
) ([]K, []any) {
	if s.IsUnset() {
		s.initializeCache()
	}

	evictedKeys := make([]K, 0)
	evictedVals := make([]any, 0)

	// Iterate over all keys in the batch
	for i, key := range keys {
		_, exists := s.cache[key]

		// If the key is new and we would exceed the configured size,
		// evict an entry according to the selected policy
		if !exists && int64(len(s.cache)+1) > s.StateCacheBase.cacheSize {
			evictedKey, evictedVal, ok := s.evictOne(keys)
			if ok {
				evictedKeys = append(evictedKeys, evictedKey)
				evictedVals = append(evictedVals, evictedVal)
			}
		}

		// Deserialize and store the value
		stateVal := s.deserializeValue(serializedValues[i])
		s.cache[key] = stateVal

		if exists {
			// Move existing key to the front (most recent)
			if elem, ok := s.keyHashmap[key]; ok {
				s.accessHistory.MoveToFront(elem)
			}
		} else {
			// Insert a new key at the front
			elem := s.accessHistory.PushFront(key)
			s.keyHashmap[key] = elem
		}
	}

	return evictedKeys, evictedVals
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
func (s *SimpleStateCache[K, V]) GetSimpleStateFlushData(
	keys []K,
	serializedKeys [][]byte,
	bucketIDs []int64,
) ([][]byte, []int64, [][]byte, [][]byte, []int64, [][]byte, [][]byte, []int64) {
	if len(keys) != len(serializedKeys) {
		log.Fatalln("keys and serializedKeys must have the same length")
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
		val = s.cache[key]

		if !val.HasValue() {
			// This is an empty state and hasn't been updated since fetch
			continue
		} else if val.IsDeleted() {

			// Mark this key for deletion no matter if it has been updated
			serializedKeysToDelete = append(
				serializedKeysToDelete,
				serializedKeys[i],
			)
			bucketIDsToDelete = append(bucketIDsToDelete, bucketIDs[i])
		} else if val.IsUpdated() || (!s.allowIncrementalSerialization && val.IsAppended()) {

			// Serialize the full state and overwrite in 2 cases:
			// 1. State is explicitly updated
			// 2. State is appended but incremental serialization is disabled
			serializedKeysToWrite = append(
				serializedKeysToWrite,
				serializedKeys[i],
			)
			bucketIDsToWrite = append(bucketIDsToWrite, bucketIDs[i])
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
			bucketIDsToMerge = append(bucketIDsToMerge, bucketIDs[i])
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

// GetSimpleState returns the cached value for the given key.  The key must
// exist (even if it represents an empty state).
func (s *SimpleStateCache[K, V]) GetSimpleState(key K) any {
	val, ok := s.cache[key]
	if !ok {
		log.Fatalln("[Simple state cache] All requested key must exist in cache – they could be empty state")
	}

	// Update LRU order
	if elem, ok := s.keyHashmap[key]; ok {
		s.accessHistory.MoveToFront(elem)
	}
	if s.evictionPolicy != nil {
		s.evictionPolicy.OnAccess(key)
	}
	return val
}

// HasSimpleState checks if a specified key is present in state
// Returns true even if value is empty
func (s *SimpleStateCache[K, V]) HasSimpleState(key K) bool {
	_, found := s.cache[key]
	return found
}

func (s *SimpleStateCache[K, V]) PutSimpleState(key K, value any) {
	if s.cache == nil {
		s.cache = make(map[K]V)
	}
	s.cache[key] = value.(V)
	if s.evictionPolicy != nil {
		s.evictionPolicy.OnInsert(key)
	}
}

func (s *SimpleStateCache[K, V]) PutSimpleStateFromSerialized(key K, serializedValue []byte) {
	if s.cache == nil {
		s.cache = make(map[K]V)
	}
	s.cache[key] = s.deserializeValue(serializedValue)
	if s.evictionPolicy != nil {
		s.evictionPolicy.OnInsert(key)
	}
}

func (s *SimpleStateCache[K, V]) DeleteSimpleState(key K) {
	delete(s.cache, key)
	if s.evictionPolicy != nil {
		s.evictionPolicy.OnDelete(key)
	}
}

func (s *SimpleStateCache[K, V]) MarkClean(key K) {
	if val, ok := s.cache[key]; ok {
		val.MarkClean()
	}
}

func (s *SimpleStateCache[K, V]) DeleteWindowState(key K, windowStart int64) {
	log.Fatalln("DeleteWindowState not implemented for SimpleStateCache")
}

func (s *SimpleStateCache[K, V]) MarkWindowStateClean(key K, windowStart int64) {
	log.Fatalln("MarkWindowStateClean not implemented for SimpleStateCache")
}

/******************************************************************************
				  Dummy API implementation for WindowStateCache
******************************************************************************/

func (s *SimpleStateCache[K, V]) SetWindowStateCache(
	keys []K,
	timestamps []int64,
	serializedValues [][]byte,
) {
	log.Fatalln("SetWindowStateCache not implemented")
}

func (s *SimpleStateCache[K, V]) GetWindowStateFlushData(
	keys []K,
	timestamps []int64,
	serializedValues [][]byte,
	bucketIDs []int64,
) ([][]byte, []int64, [][]byte, [][]byte, []int64, [][]byte, [][]byte, []int64) {
	log.Fatalln("GetWindowStateFlushData not implemented")
	return nil, nil, nil, nil, nil, nil, nil, nil
}

func (s *SimpleStateCache[K, V]) GetWindowState(
	key K,
	timestamp int64,
) any {
	log.Fatalln("GetWindowState not implemented")
	return nil
}

func (s *SimpleStateCache[K, V]) PutWindowStateFromSerialized(
	key K,
	windowStart int64,
	serializedValue []byte,
) {
	log.Fatalln("PutWindowStateFromSerialized not implemented")
}

func (s *SimpleStateCache[K, V]) HasWindowState(key K, windowStart int64) bool {
	log.Fatalln("HasWindowState not implemented for SimpleStateCache")
	return false
}
