package stateCache

import (
	"github.com/CS-551/HoloStream/api/stateClient/stateType"
	"github.com/CS-551/HoloStream/internal/network"
)

/*
Interface for state cache. A StateCache corresponds to a state defined in the
stateful operator (multi-state operator will have multiple StateCache).
StateCache is used to cache state in the operator space (memory) to avoid
frequent StateService access.

We have 2 state cache implementations:
- SimpleStateCache: regular key to value mapping
- WindowStateCache: nested mapping from key to (timestamp to value)
*/


// adding EvictionPolicy and WindowCacheKey from feat/cross-batch branch
type EvictionPolicy[T comparable] interface {
	OnInsert(key T)
	OnAccess(key T)
	OnDelete(key T)
	Reset()
	Size() int // number of keys in cache rn
	Evict() (T, bool) // T: key to be evicted, bool is whether that key exists/ was found
}

type WindowCacheKey[K comparable] struct {
	Key         K
	WindowStart int64
}

type StateCache[K comparable] interface {
	// Setup at task placement time. Input: if allow incremental serialization
	// at state flush (this is only needed for ListState with append-only)
	Setup(bool, int64, string)

	// Clear the cache: reset the cache map to nil.
	// We adopt per-batch cache. CleanUp() is used to clear the cache before
	// prefetch for the new batch - this is to avoid mistakly access outdated
	// cache.
	CleanUp()

	// Check if the cache is unset. Safety check: raise error if accessing
	// unset cache.
	IsUnset() bool

	// Runs eviction when cross batch caching is on
	EvictIfNeeded() (K, any, bool) 		// adding return vals for dirty write prevention

	/**************************************************************************
							 APIs for SimpleStateCache
	**************************************************************************/

	// Set cache with pre-fetched serialized values.
	SetSimpleStateCache([]K, [][]byte) ([]K, []any) // changed to return slices of evicted keys & values

	// Identify state in the cache that needs to be flushed to StateService
	// (updated since last fetch). This includes both updated states and states
	// marked for deletion. Return:
	// 1. Serialized keys to write to StateService
	// 2. Bucket IDs of the keys to write to StateService
	// 3. Serialized values to write to StateService
	// 4. Serialized keys to merge to StateService
	// 5. Bucket IDs of the keys to merge to StateService
	// 6. Serialized values to merge to StateService
	// 7. Serialized keys to be deleted from StateService
	// 8. Bucket IDs of the keys to be deleted from StateService
	GetSimpleStateFlushData(
		[]K,
		[][]byte,
		[]int64,
	) ([][]byte, []int64, [][]byte, [][]byte, []int64, [][]byte, [][]byte, []int64)

	// Point query: get the state value for a key from the cache. There must
	// exist the requested key though it could be an empty state.
	GetSimpleState(K) any

	ConfigureSimpleEvictionPolicy(policy EvictionPolicy[K], capacity int)

	/**************************************************************************
							 APIs for WindowStateCache
	**************************************************************************/

	// configure cross batch cache eviction policy for window state cache
	ConfigureWindowEvictionPolicy(policy EvictionPolicy[WindowCacheKey[K]], capacity int)
	
	// Set cache with pre-fetched serialized values.
	SetWindowStateCache([]K, []int64, [][]byte)
	PutWindowStateFromSerialized(K, int64, []byte) (K, any, bool)

	// Identify state in the cache that needs to be flushed to StateService
	// (updated since last fetch). This includes both updated states and states
	// marked for deletion. Return:
	// 1. Serialized keys to write to StateService
	// 2. Bucket IDs of the keys to write to StateService
	// 3. Serialized values to write to StateService
	// 4. Serialized keys to merge to StateService
	// 5. Bucket IDs of the keys to merge to StateService
	// 6. Serialized values to merge to StateService
	// 7. Serialized keys to be deleted from StateService
	// 8. Bucket IDs of the keys to be deleted from StateService
	GetWindowStateFlushData(
		[]K,
		[]int64,
		[][]byte,
		[]int64,
	) ([][]byte, []int64, [][]byte, [][]byte, []int64, [][]byte, [][]byte, []int64)

	// Point query: get the state value for a window (key/windowStartTime pair)
	// from the cache. There must exist the requested key though it could be an
	// empty state.
	GetWindowState(K, int64) any

	HasSimpleState(key K) bool
	HasWindowState(key K, windowStart int64) bool
	PutSimpleState(key K, value any) (K, any, bool)
	PutSimpleStateFromSerialized(key K, serializedValue []byte) (K, any, bool)
	DeleteSimpleState(key K)
	MarkClean(key K)
	DeleteWindowState(key K, windowStart int64)
	MarkWindowStateClean(key K, windowStart int64)
}

// Common struct for both SimpleStateCache and WindowStateCache.
type StateCacheBase[V stateType.StateType] struct {
	// Allow incremental serialization for state flush. This is only used for
	// ListState with append operation. If enabled and ListState update is
	// append-only, we only serialize the newly appended values for flush.
	allowIncrementalSerialization bool

	// cache size limit (in terms of # unique keys, k-v pairs)
	cacheSize int64
	cachePolicy string  // "random" or "lru"

	// Every StateCache can have different state types. We maintain Tuple
	// codec functions for each StateCache.
	valueEncoder network.TupleEncoder
	valueDecoder network.TupleDecoder
	valueSizer   network.TupleSizer
}

func newStateCacheBase[V stateType.StateType]() *StateCacheBase[V] {
	return &StateCacheBase[V]{}
}

/******************************************************************************
						      Common helper utils
******************************************************************************/

// Setup at runtime (task placement time) - init codec
func (s *StateCacheBase[V]) setup(allowIncSerialization bool, cacheSize int64, cachePolicy string) {
	var v V
	v = v.New().(V)
	s.valueEncoder = v.GetTupleEncoder()
	s.valueDecoder = v.GetTupleDecoder()
	s.valueSizer = v.GetTupleSizer()
	s.allowIncrementalSerialization = allowIncSerialization
	s.cachePolicy = cachePolicy
	s.cacheSize = cacheSize
}

// Allocate a new state value and deserialize the serializedValue into it.
func (s *StateCacheBase[V]) deserializeValue(serializedValue []byte) V {
	var value V
	value = value.New().(V)

	// Note that the fetched value bytes can be nil or empty:
	// nil: Local read returns nil for non-existing key
	// empty []byte: Remote read returns empty []byte for non-existing key
	if len(serializedValue) > 0 {
		value.Deserialize(s.valueDecoder, serializedValue)
	}
	return value
}
