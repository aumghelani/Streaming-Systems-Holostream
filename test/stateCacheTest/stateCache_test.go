package statecachetest

import (
	"log"
	"testing"

	"github.com/CS-551/HoloStream/api/stateClient/stateCache"
	"github.com/CS-551/HoloStream/api/stateClient/stateType"
	"github.com/CS-551/HoloStream/api/tuple"
	"github.com/CS-551/HoloStream/internal/configuration"
)

func TestCacheEvictionCorrectness(t *testing.T) {
	config := configuration.ReadConfig("../../config.yaml")
	config.CrossBatchCacheCapacity = 4
	log.Printf("[Test] Caching policy used %v", config.CrossBatchEvictionPolicy)
	cache := stateCache.NewSimpleStateCache[
		int64,
		*stateType.ValueState[*tuple.Tuple1[int64]],
	]()

	cache.Setup(false, config.CrossBatchCacheCapacity, config.CrossBatchEvictionPolicy)

	// Populate with CacheSize unique keys
	keys1 := []int64{1, 2, 3, 4}
	serializedvalues1 := make([][]byte, 4)
	for i, key := range keys1 {
		tup := tuple.NewTuple1(key)
		stateval := stateType.NewValueState(tup)
		serializedvalues1[i] = stateval.Serialize(stateval.GetTupleSizer(), stateval.GetTupleEncoder())
	}
	cache.SetSimpleStateCache(keys1, serializedvalues1)
	log.Printf("[Cache] %v", cache)
	// verify if all the keys are in the cache
	for _, key := range keys1 {
		// Will throw error if key not present
		cache.GetSimpleState(key)
	}

	// Populate with another CacheSize sized unique keys different from the
	// original
	keys2 := []int64{5, 6, 7, 8}
	serializedvalues2 := make([][]byte, 4)
	for i, key := range keys2 {
		tup := tuple.NewTuple1(key)
		stateval := stateType.NewValueState(tup)
		serializedvalues2[i] = stateval.Serialize(stateval.GetTupleSizer(), stateval.GetTupleEncoder())
	}
	cache.SetSimpleStateCache(keys2, serializedvalues2)
	log.Printf("[Cache] %v", cache)

	// So the cache should now only have the new keys, verify all the keys
	// present in the cache are the new keys
	for _, key := range keys2 {
		// Will throw error if key not present
		cache.GetSimpleState(key)
	}

	// Insert 2 keys to check if they exist in the batch
	keys3 := []int64{9, 10}
	serializedvalues3 := make([][]byte, 2)
	for i, key := range keys3 {
		tup := tuple.NewTuple1(key)
		stateval := stateType.NewValueState(tup)
		serializedvalues3[i] = stateval.Serialize(stateval.GetTupleSizer(), stateval.GetTupleEncoder())
	}
	cache.SetSimpleStateCache(keys3, serializedvalues3)
	log.Printf("[Cache] %v", cache)

	// So the cache should now only have the new keys, verify all the keys
	// present in the cache are the new keys
	for _, key := range keys3 {
		// Will throw error if key not present
		cache.GetSimpleState(key)
	}
}
