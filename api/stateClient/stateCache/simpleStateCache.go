package stateCache

import (
	"container/list"
	"log"
	"strings"

	"github.com/CS-551/HoloStream/api/stateClient/stateType"
)

type SimpleStateCache[K comparable, V stateType.StateType] struct {
	*StateCacheBase[V]

	// Stores the actual key-value pairs
	cache map[K]V

	// Direct pointer to list elements for easier access
	keyHashmap map[K]*list.Element

	// Stores the keys in order of accessed times (most recent --> oldest)
	accessHistory *list.List
}

var _ StateCache[any] = (*SimpleStateCache[any, stateType.StateType])(
	nil,
)

// Init at job graph construction time
func NewSimpleStateCache[K comparable, V stateType.StateType]() *SimpleStateCache[K, V] {
	rand.Seed(time.Now().UnixNano())
	return &SimpleStateCache[K, V]{
		StateCacheBase: newStateCacheBase[V](),
		accessHistory: list.New(),
		keyHashmap: make(map[K]*list.Element),
	}
}

// ---------------------------------------------------------------------------
// Helper functions
// -----------------------------------------------------------------------

// initializeCache creates the underlying data structures for a new batch
func (s *SimpleStateCache[K, V]) initializeCache() {
	s.cache = make(map[K]V)
	s.keyHashmap = make(map[K]*list.Element)
	s.accessHistory = list.New()
}

// evictLRU removes the least‑recently used key from the cache
func (s *SimpleStateCache[K, V]) evictLRU(nonRemovableKeys []K) (K, V, bool) {  // adding return for key, value, and bool
	var emptyK K
	var emptyV V
	if s.accessHistory == nil {
		return emptyK, emptyV, false
	}
	lruElem := s.accessHistory.Back()
	for {
		if lruElem == nil {
			return emptyK, emptyV, false
		}
		lruKey := lruElem.Value.(K)
		// list.Value is the key (type K)
		if slices.Contains(nonRemovableKeys, lruKey) {
			lruElem = lruElem.Prev()
		} else {
			evictedVal := s.cache[lruKey]	// save value before permanently deleting
			delete(s.cache, lruKey)
			delete(s.keyHashmap, lruKey)
			s.accessHistory.Remove(lruElem)
			return lruKey, evictedVal, true
		}
	}
}

func (s *SimpleStateCache[K, V]) evictRandom(nonRemovableKeys []K) (K, V, bool) {
	var emptyK K
	var emptyV V
	if len(s.cache) == 0 {
		return emptyK, emptyV, false
	}
	removableKeys := make([]K, 0)
	for key := range s.cache {
		if !slices.Contains(nonRemovableKeys, key) {
			removableKeys = append(removableKeys, key)
		}
	}
	if len(removableKeys) == 0 {
		return emptyK, emptyV, false
	}

	evictKey := removableKeys[rand.Intn(len(removableKeys))]

	evictedVal := s.cache[evictKey]

	delete(s.cache, evictKey)
	if elem, ok := s.keyHashmap[evictKey]; ok {
		s.accessHistory.Remove(elem)
		delete(s.keyHashmap, evictKey)
	}
	return evictKey, evictedVal, true 
}

/******************************************************************************
						  Implement StateCache interface
******************************************************************************/

// Setup at runtime (task placement time) - init codec
func (s *SimpleStateCache[K, V]) Setup(allowIncSerialization bool, capacity int, policy string) {
	s.setup(allowIncSerialization)
	s.evictionCapacity = capacity
	switch strings.ToLower(policy) { // config.CrossBatchEvictionPolicy
	case "random":
		s.evictionPolicy = NewRandomEvictionPolicy[K]()
	case "lru":
		s.evictionPolicy = NewLRUEvictionPolicy[K]()
	default:
		log.Printf("Unknown cache policy '%s', defaulting to LRU", policy)
		s.evictionPolicy = NewLRUEvictionPolicy[K]()
	}
}

// Clear the cache
func (s *SimpleStateCache[K, V]) CleanUp() {
	s.cache = nil
	s.keyHashmap = nil
	s.accessHistory = nil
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

// Cache eviction immplementation logic!!
func (s *SimpleStateCache[K, V]) EvictIfNeeded() (K, any, bool) { // returning key, value, and bool for stateClient flush / to prevent dirty write
	var emptyKey K // filler in case we want to return empty k-v
	// return if no eviction policy or cache capacity is set
	if s.evictionPolicy == nil || s.evictionCapacity <= 0 {
		return emptyKey, nil, false
	}
	// evict key if above capacity
	if s.evictionPolicy.Size() > s.evictionCapacity {
		evictedKey, exists := s.evictionPolicy.Evict()
		if exists {
			val := s.cache[evictedKey]
			delete(s.cache, evictedKey)
			log.Printf("Evicted key: %v !", evictedKey)
			return evictedKey, val, true // must return these for stateClient flush (will check IsUpdated)
		}
	}
	return emptyKey, nil, false
}

// Reset the cache with fetched values.
// 1. Hard reset the cache - cache is used within the scope of a batch
// 2. Deserialize the fetched values and populate the cache

func (s *SimpleStateCache[K, V]) SetSimpleStateCache(
	keys []K,
	serializedValues [][]byte,
) { // added return types
	// Hard reset the cache
	s.cache = make(map[K]V)
	if s.evictionPolicy != nil {
		s.evictionPolicy.Reset() // reset evictPolicy too
	}

	evictedKeys := make([]K, 0)
	evictedVals := make([]any, 0)

	// Iterate over all keys in the batch
	for i, key := range keys {
		_, exists := s.cache[key]

		// If the key is new and we would exceed the configured size,
		// evict an entry according to the selected policy
		if !exists && int64(len(s.cache)+1) > s.StateCacheBase.cacheSize {
			switch s.StateCacheBase.cachePolicy {
			case "lru":
				s.evictLRU(keys)
			case "random":
				s.evictRandom(keys)
			default:
				// Default to LRU
				s.evictLRU(keys)
			}
		}

		// deserialize & store vals
		stateVal := s.deserializeValue(serializedValues[i])
		s.cache[key] = stateVal

		if s.evictionPolicy != nil {
			s.evictionPolicy.OnInsert(key)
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
	// move LRU key to front when accessed!
	if s.cachePolicy == "lru" {
		if elem, exists := s.keyHashmap[key]; exists {
			s.accessHistory.MoveToFront(elem)
		}
	}
	return val
}

// HasSimpleState checks if a specified key is present in state
// Returns true even if value is empty
func (s *SimpleStateCache[K, V]) HasSimpleState(key K) bool {
	_, found := s.cache[key]
	return found
}

func (s *SimpleStateCache[K, V]) PutSimpleState(key K, value any) (K, any, bool) { // added key, value, bool return
	if s.cache == nil {
		s.cache = make(map[K]V)
	}
	// check if key exists
	_, exists := s.cache[key]
	s.cache[key] = value.(V)
	if s.evictionPolicy != nil {
		if exists {
			s.evictionPolicy.OnAccess(key)
		} else {
			s.evictionPolicy.OnInsert(key) // moved this to case where key doesn't already exist
		}
	}
	return s.EvictIfNeeded()
}

func (s *SimpleStateCache[K, V]) PutSimpleStateFromSerialized(key K, serializedValue []byte) (K, any, bool) { // added return types
	if s.cache == nil {
		//s.cache = make(map[K]V)
		s.initializeCache()
	}
	var evictedKey K
	var evictedVal V
	var evicted bool
	_, exists := s.cache[key]

	// if cache is full and want to add a new key, trigger eviction!
	if !exists && s.cacheSize > 0 && int64(len(s.cache)) >= s.cacheSize {
		// Pass an empty slice since there are no nonRemovableKeys in this context yet
		var noKeys []K 
		if s.cachePolicy == "lru" {
			evictedKey, evictedVal, evicted = s.evictLRU(noKeys)
		} else if s.cachePolicy == "random" {
			evictedKey, evictedVal, evicted = s.evictRandom(noKeys)
		}
	}
	// check if key exists
	_, exists := s.cache[key]
	s.cache[key] = s.deserializeValue(serializedValue)
	if s.evictionPolicy != nil {
		if exists {
			s.evictionPolicy.OnAccess(key)
		} else {
			s.evictionPolicy.OnInsert(key) // moved this to case where key doesn't already exist
		}
	}
	return s.EvictIfNeeded()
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
) (K, any, bool) { // adding return
	log.Fatalln("PutWindowStateFromSerialized not implemented")
	var emptyKey K
	return emptyKey, nil, false // adding return
}

func (s *SimpleStateCache[K, V]) HasWindowState(key K, windowStart int64) bool {
	log.Fatalln("HasWindowState not implemented for SimpleStateCache")
	return false
}
