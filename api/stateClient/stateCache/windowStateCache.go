package stateCache

import (
	"container/list"
	"log"
	"strings"

	"github.com/CS-551/HoloStream/api/stateClient/stateType"
)

// Adding helper struct to store both parts of 2d key in the list
type windowKey[K comparable] struct {
    key         K
    windowStart int64
}

type WindowStateCache[K comparable, V stateType.StateType] struct {
	*StateCacheBase[V]

	cache map[K]map[int64]V

	// Direct pointer to list elements for easier access
	keyHashmap map[K]map[int64]*list.Element 	// nested map 
	// Stores the keys in order of accessed times (most recent --> oldest)
	accessHistory *list.List

	numWindows int64

}

var _ StateCache[any] = (*WindowStateCache[any, stateType.StateType])(
	nil,
)

// Init at job graph construction time
func NewWindowStateCache[K comparable, V stateType.StateType]() *WindowStateCache[K, V] {
	return &WindowStateCache[K, V]{
		StateCacheBase: newStateCacheBase[V](),
		accessHistory: list.New(),
		keyHashmap: make(map[K]map[int64]*list.Element),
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
	s.numWindows = 0
	s.accessHistory = list.New()
	s.keyHashmap = make(map[K]map[int64]*list.Element)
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

func (s *WindowStateCache[K, V]) EvictIfNeeded() (K, any, bool) {	// adding return key value bool; for dirty write prevention (for stateClient flush)
	var emptyKey K // filler in case we want to return empty k-v
	// return if no eviction policy or cache capacity is set
	if s.evictionPolicy == nil || s.evictionCapacity <= 0 {
		return emptyKey, nil, false
	}
	if s.evictionPolicy.Size() > s.evictionCapacity {
		windowKey, exists := s.evictionPolicy.Evict()
		if exists {
			// using WindowCacheKey[K] {Key, WindowStart}
			if windows, ok := s.cache[windowKey.Key]; ok {
				val := windows[windowKey.WindowStart]
				delete(windows, windowKey.WindowStart)
				return windowKey.Key, val, true
			}
		}
	}
	return emptyKey, nil, false
}

// Reset the cache with fetched values.
// 1. Hard reset the cache - cache is used within the scope of a batch
// 2. Deserialize the fetched values and populate the cache
// 3. Evict random entries when cache exceeds size limit
func (s *WindowStateCache[K, V]) SetWindowStateCache(
	keys []K,
	timestamps []int64,
	serializedValues [][]byte,
) {
	// Hard reset the cache
	s.cache = make(map[K]map[int64]V)
	s.keyHashmap = make(map[K]map[int64]*list.Element)
	s.accessHistory = list.New()
	s.numWindows = 0

	for i, key := range keys {
		if _, exists := s.cache[key]; !exists && len(s.cache)+1 > s.cacheSize {
			if len(removableKeys) > 0 {
				var selectedIdx int
				var evictedKey K
				switch s.StateCacheBase.cachePolicy {
				case "random":
					selectedIdx = rand.IntN(len(removableKeys))
					evictedKey = removableKeys[selectedIdx]
				// TODO: Add LRU and other policies in future
				default:
					// random eviction is the default policy
					selectedIdx = rand.IntN(len(removableKeys))
					evictedKey = removableKeys[selectedIdx]
				}
				delete(s.cache, evictedKey)
				removableKeys = append(
					removableKeys[:selectedIdx],
					removableKeys[selectedIdx+1:]...)
			}
		}

		stateVal := s.deserializeValue(serializedValues[i])
		windowStart := timestamps[i]

		if _, ok := s.cache[key]; !ok {
            s.cache[key] = make(map[int64]V)
            s.keyHashmap[key] = make(map[int64]*list.Element)
        }

		if windows, ok := s.cache[key]; ok {
			//windows[timestamps[i]] = stateVal
			if _, exists := windows[windowStart]; !exists {
				s.numWindows++
				wk := windowKey[K]{key: key, windowStart: windowStart}
				element := s.accessHistory.PushFront(wk)
				s.keyHashmap[key][timestamps[i]] = element
			}
			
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

// updated to return (K, int64, any, bool)
func (s *WindowStateCache[K, V]) PutWindowStateFromSerialized(
	key K,
	windowStart int64,
	serializedValue []byte,
) (K, any, bool) {		// added return vals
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
		} else{
			s.evictionPolicy.OnInsert(windowKey) // insert window key
		}	
	}
	return s.EvictIfNeeded() // adding in case adding keys moves cache past capacity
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
) ([]K, []any) { // added return keys & values slices
	log.Fatalln("SetSimpleStateCache not implemented")
	return nil, nil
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
