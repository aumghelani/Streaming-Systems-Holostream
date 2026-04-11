package stateCache

import (
	"log"
	"math/rand/v2"
	"slices"
	"container/list"

	"github.com/CS-551/HoloStream/api/stateClient/stateType"
)

type SimpleStateCache[K comparable, V stateType.StateType] struct {
	*StateCacheBase[V]

	cache map[K]V

	evictionList *list.List
	//listElements map[K]*list.Element
}

var _ StateCache[any] = (*SimpleStateCache[any, stateType.StateType])(
	nil,
)

// Init at job graph construction time
func NewSimpleStateCache[K comparable, V stateType.StateType]() *SimpleStateCache[K, V] {
	return &SimpleStateCache[K, V]{
		StateCacheBase: newStateCacheBase[V](),
		evictionList: list.New(),
	}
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
}

// Check if the cache is unset
func (s *SimpleStateCache[K, V]) IsUnset() bool {
	return s.cache == nil
}

// Reset the cache with fetched values.
// 1. Hard reset the cache - cache is used within the scope of a batch
// 2. Deserialize the fetched values and populate the cache
func (s *SimpleStateCache[K, V]) SetSimpleStateCache(
	keys []K,
	serializedValues [][]byte,
) ([]K, []any) { // added return types (keysand values slice)
	// hold evicted data (to be checked against state backend to prevent dirty reads)
	var evictedKeys []K
	var evictedVals []any
	// // Hard reset the cache
	// s.cache = make(map[K]V)
	if s.cache == nil {
		s.cache = make(map[K]V)
	}

	// Keys present in cache but not in input batch
	removableKeys := []K{}
	for cachedKey := range s.cache {
		if !slices.Contains(keys, cachedKey) {
			removableKeys = append(removableKeys, cachedKey)
		}
	}

	s2 := rand.NewPCG(rand.Uint64(), rand.Uint64())
	r2 := rand.New(s2)

	for i, key := range keys {
		if _, exists := s.cache[key]; !exists && int64(len(s.cache)+1) > s.StateCacheBase.cacheSize {
			if len(removableKeys) > 0 {
				var selectedIdx int
				var evictedKey K
				switch s.StateCacheBase.cachePolicy {
				case "random":
					selectedIdx = r2.IntN(len(removableKeys))
					evictedKey = removableKeys[selectedIdx]
				// TODO: Add LRU and other policies in future
				case "lru":

					continue
				default:
					// random eviction is the default policy
					selectedIdx = r2.IntN(len(removableKeys))
					evictedKey = removableKeys[selectedIdx]
				}
				// before deleting keys permamently, hold a copy of the to-be-evicted keys & values 
				evictedKeys = append(evictedKeys, evictedKey)
				evictedVals = append(evictedVals, s.cache[evictedKey])

				delete(s.cache, evictedKey)
				removableKeys = append(
					removableKeys[:selectedIdx],
					removableKeys[selectedIdx+1:]...)
			}
		}

		stateVal := s.deserializeValue(serializedValues[i])
		s.cache[key] = stateVal
	}
	return evictedKeys, evictedVals 	// return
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

// Get the state by key. The key must be present in the cache even though it
// could be an empty state - SetSimpleStateCache init an empty state for
// non-existing keys
func (s *SimpleStateCache[K, V]) GetSimpleState(key K) any {
	val, ok := s.cache[key]
	if !ok {
		log.Fatalln(
			"[Simple state cache] All requested key must exist in cache - they could be empty state",
		)
	}
	return val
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
