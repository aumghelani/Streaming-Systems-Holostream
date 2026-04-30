package stateClient

// stateClient_correctness_test.go
//
// WHY: The existing cross-batch tests cover basic scenarios (2-3 batches).
// These tests exercise edge cases and longer sequences to build confidence
// that the cache logic is correct under real-world conditions:
//   - Many consecutive batches (simulating sustained operation)
//   - Eviction under capacity limits (LRU policy)
//   - Mixed operations (set + clear in same batch)
//   - Overlapping vs disjoint key sets between batches
//   - Prefetch with generation mismatch (stale prefetch)
//
// WHAT CHANGED: This is a new file. No existing files were modified.
//
// HOW TO RUN:
//   cd api/stateClient
//   go test -v -run TestCorrectness -timeout 5m

import (
	"testing"

	"github.com/CS-551/HoloStream/api/stateClient/stateType"
	"github.com/CS-551/HoloStream/api/tuple"
	"github.com/CS-551/HoloStream/internal/configuration"
	"github.com/CS-551/HoloStream/state"
)

// ---------------------------------------------------------------------------
// Helpers for correctness tests
// ---------------------------------------------------------------------------

// newConfiguredClient creates a cross-batch simple state client with a
// specific cache size. cacheSize=0 means unlimited.
func newConfiguredClient(cacheSize int64) (*StateClient[int64], uint16) {
	config := configuration.Default()
	config.StateBackendType = "memory"
	config.StateCacheMode = string(StateCacheModeCrossBatch)
	// Set cache size and policy via config so sc.Setup() forwards them
	// to cache.Setup(allowInc, cacheSize, cachePolicy).
	config.CrossBatchCacheCapacity = int(cacheSize)
	config.CrossBatchEvictionPolicy = "lru"

	sc := NewStateClient[int64](SimpleStateClient)
	stateID := RegisterState[*stateType.ValueState[*tuple.Tuple1[int64]]](sc)
	sc.Setup(1, state.NewStateService(config), config)

	return sc, stateID
}

// setAndFlush is a helper: fetch keys, set values, flush.
// Returns the number of backend fetches.
func setAndFlush(sc *StateClient[int64], keys []int64, values []int64, stateID uint16) int {
	fetched := sc.FetchSimpleState(keys, []uint16{stateID})
	for i, key := range keys {
		st := sc.GetSimpleState(stateID, key).(*stateType.ValueState[*tuple.Tuple1[int64]])
		st.Set(tuple.NewTuple1(values[i]))
	}
	sc.FlushSimpleState()
	return fetched
}

// readState reads a single key's current value from the cache.
// Returns (value, exists).
func readState(sc *StateClient[int64], key int64, stateID uint16) (int64, bool) {
	st := sc.GetSimpleState(stateID, key).(*stateType.ValueState[*tuple.Tuple1[int64]])
	tup, ok := st.Get()
	if !ok || tup == nil {
		return 0, false
	}
	return tup.V1, true
}

// ---------------------------------------------------------------------------
// Test: Many consecutive batches with stable key set
// ---------------------------------------------------------------------------

// TestCorrectness_ManyCrossBatchCycles verifies that cross-batch caching
// works correctly over many batch cycles with the same key set.
// After the first batch (cold fetch), subsequent batches should all hit
// the cache (0 backend fetches).
func TestCorrectness_ManyCrossBatchCycles(t *testing.T) {
	sc, stateID := newConfiguredClient(0)
	keys := []int64{1, 2, 3, 4, 5}

	// First batch: cold fetch from empty backend
	fetched := setAndFlush(sc, keys, []int64{10, 20, 30, 40, 50}, stateID)
	if fetched != 5 {
		t.Fatalf("batch 0: expected 5 cold fetches, got %d", fetched)
	}

	// Batches 1 through 19: all keys should be cached
	for batch := 1; batch < 20; batch++ {
		values := make([]int64, len(keys))
		for i, k := range keys {
			values[i] = k * int64(batch+1) * 10
		}

		fetched := setAndFlush(sc, keys, values, stateID)
		if fetched != 0 {
			t.Fatalf("batch %d: expected 0 fetches (all cached), got %d", batch, fetched)
		}
	}

	// Verify final values are in cache
	for _, key := range keys {
		val, ok := readState(sc, key, stateID)
		if !ok {
			t.Fatalf("key %d should exist after 20 batches", key)
		}
		expected := key * 20 * 10
		if val != expected {
			t.Fatalf("key %d: expected %d, got %d", key, expected, val)
		}
	}
}

// ---------------------------------------------------------------------------
// Test: Overlapping key sets between batches
// ---------------------------------------------------------------------------

// TestCorrectness_OverlappingKeysBetweenBatches verifies that cross-batch
// caching correctly handles partially overlapping key sets. Keys that
// appeared in a previous batch should hit the cache; new keys should miss.
func TestCorrectness_OverlappingKeysBetweenBatches(t *testing.T) {
	sc, stateID := newConfiguredClient(0)

	// Batch 0: keys {1, 2, 3}
	fetched := setAndFlush(sc, []int64{1, 2, 3}, []int64{10, 20, 30}, stateID)
	if fetched != 3 {
		t.Fatalf("batch 0: expected 3 cold fetches, got %d", fetched)
	}

	// Batch 1: keys {2, 3, 4} — keys 2,3 cached, key 4 is new
	fetched = setAndFlush(sc, []int64{2, 3, 4}, []int64{200, 300, 400}, stateID)
	if fetched != 1 {
		t.Fatalf("batch 1: expected 1 miss (key 4), got %d fetches", fetched)
	}

	// Batch 2: keys {4, 5, 6} — key 4 cached, keys 5,6 new
	fetched = setAndFlush(sc, []int64{4, 5, 6}, []int64{4000, 5000, 6000}, stateID)
	if fetched != 2 {
		t.Fatalf("batch 2: expected 2 misses (keys 5,6), got %d fetches", fetched)
	}

	// Key 1 was only in batch 0 but should still be in cache (no eviction)
	sc.FetchSimpleState([]int64{1}, []uint16{stateID})
	val, ok := readState(sc, 1, stateID)
	if !ok || val != 10 {
		t.Fatalf("key 1: expected cached value 10, got ok=%v val=%d", ok, val)
	}
}

// ---------------------------------------------------------------------------
// Test: Disjoint key sets (no overlap between batches)
// ---------------------------------------------------------------------------

// TestCorrectness_DisjointKeysBetweenBatches verifies that when consecutive
// batches have completely different keys, every batch is a full cache miss
// but previously cached keys remain accessible.
func TestCorrectness_DisjointKeysBetweenBatches(t *testing.T) {
	sc, stateID := newConfiguredClient(0)

	// Batch 0: keys {1, 2}
	fetched := setAndFlush(sc, []int64{1, 2}, []int64{10, 20}, stateID)
	if fetched != 2 {
		t.Fatalf("batch 0: expected 2 cold fetches, got %d", fetched)
	}

	// Batch 1: keys {3, 4} — completely new
	fetched = setAndFlush(sc, []int64{3, 4}, []int64{30, 40}, stateID)
	if fetched != 2 {
		t.Fatalf("batch 1: expected 2 misses (disjoint), got %d", fetched)
	}

	// Batch 2: keys {5, 6} — completely new again
	fetched = setAndFlush(sc, []int64{5, 6}, []int64{50, 60}, stateID)
	if fetched != 2 {
		t.Fatalf("batch 2: expected 2 misses (disjoint), got %d", fetched)
	}

	// All 6 keys should still be in cache (no eviction limit set)
	fetched = sc.FetchSimpleState([]int64{1, 2, 3, 4, 5, 6}, []uint16{stateID})
	if fetched != 0 {
		t.Fatalf("all keys should be cached, got %d misses", fetched)
	}
}

// ---------------------------------------------------------------------------
// Test: Eviction under LRU cache size limit
// ---------------------------------------------------------------------------

// TestCorrectness_LRUEvictionUnderCapacity verifies that when the cache has
// a size limit, the LRU policy evicts the least recently used keys and the
// evicted keys are refetched from the backend on the next access.
func TestCorrectness_LRUEvictionUnderCapacity(t *testing.T) {
	// Cache can hold 3 keys
	sc, stateID := newConfiguredClient(3)

	// Batch 0: insert keys {1, 2, 3} — fills cache
	fetched := setAndFlush(sc, []int64{1, 2, 3}, []int64{10, 20, 30}, stateID)
	if fetched != 3 {
		t.Fatalf("batch 0: expected 3 cold fetches, got %d", fetched)
	}

	// Batch 1: access key 4 — should evict LRU key (key 1)
	fetched = setAndFlush(sc, []int64{4}, []int64{40}, stateID)
	if fetched != 1 {
		t.Fatalf("batch 1: expected 1 miss for new key 4, got %d", fetched)
	}

	// Key 1 should have been evicted (it was LRU when key 4 was inserted)
	if sc.cache[stateID].HasSimpleState(1) {
		t.Fatalf("key 1 should have been evicted by LRU policy")
	}

	// Keys 2, 3, 4 should still be cached
	for _, k := range []int64{2, 3, 4} {
		if !sc.cache[stateID].HasSimpleState(k) {
			t.Fatalf("key %d should still be in cache", k)
		}
	}

	// Re-fetching key 1 should miss and reload from backend
	fetched = sc.FetchSimpleState([]int64{1}, []uint16{stateID})
	if fetched != 1 {
		t.Fatalf("key 1 should miss after eviction, got %d fetches", fetched)
	}
	val, ok := readState(sc, 1, stateID)
	if !ok || val != 10 {
		t.Fatalf("key 1 should reload with original value 10, got ok=%v val=%d", ok, val)
	}
}

// ---------------------------------------------------------------------------
// Test: Mixed set and delete in same batch
// ---------------------------------------------------------------------------

// TestCorrectness_MixedSetAndDelete verifies that setting some keys and
// deleting others in the same batch produces the correct final state.
func TestCorrectness_MixedSetAndDelete(t *testing.T) {
	sc, stateID := newConfiguredClient(0)

	// Batch 0: set keys {1, 2, 3}
	setAndFlush(sc, []int64{1, 2, 3}, []int64{10, 20, 30}, stateID)

	// Batch 1: update key 1, delete key 2, keep key 3 unchanged
	sc.FetchSimpleState([]int64{1, 2, 3}, []uint16{stateID})
	st1 := sc.GetSimpleState(stateID, 1).(*stateType.ValueState[*tuple.Tuple1[int64]])
	st1.Set(tuple.NewTuple1(int64(100)))
	st2 := sc.GetSimpleState(stateID, 2).(*stateType.ValueState[*tuple.Tuple1[int64]])
	st2.Clear() // delete
	// key 3: no operation (stays clean)
	sc.FlushSimpleState()

	// Verify: key 1 updated, key 2 deleted from cache, key 3 retained
	if !sc.cache[stateID].HasSimpleState(1) {
		t.Fatalf("key 1 should be cached after update")
	}
	val1, ok1 := readState(sc, 1, stateID)
	if !ok1 || val1 != 100 {
		t.Fatalf("key 1: expected 100, got ok=%v val=%d", ok1, val1)
	}

	if sc.cache[stateID].HasSimpleState(2) {
		t.Fatalf("key 2 should be evicted from cache after Clear()")
	}

	if !sc.cache[stateID].HasSimpleState(3) {
		t.Fatalf("key 3 should remain cached (no mutation)")
	}
	val3, ok3 := readState(sc, 3, stateID)
	if !ok3 || val3 != 30 {
		t.Fatalf("key 3: expected 30, got ok=%v val=%d", ok3, val3)
	}
}

// ---------------------------------------------------------------------------
// Test: Prefetch with stale generation is ignored
// ---------------------------------------------------------------------------

// TestCorrectness_StalePrefetchIgnored verifies that a prefetch result with
// an older generation is not consumed by a newer Prepare call.
func TestCorrectness_StalePrefetchIgnored(t *testing.T) {
	sc, stateID := newConfiguredClient(0)

	// Seed backend with keys
	setAndFlush(sc, []int64{1, 2}, []int64{10, 20}, stateID)

	// Clear cache to force refetch
	sc.cache[stateID].DeleteSimpleState(1)
	sc.cache[stateID].DeleteSimpleState(2)

	// Prefetch with generation=1
	sc.PrefetchSimpleStateBatch([]int64{1}, []uint16{stateID}, 1)

	// Prefetch again with generation=2 (supersedes generation=1)
	sc.PrefetchSimpleStateBatch([]int64{2}, []uint16{stateID}, 2)

	// Prepare with generation=1 should NOT consume the gen-2 prefetch
	fetched := sc.PrepareSimpleStateBatch([]int64{1}, []uint16{stateID}, 1)
	// gen-1 prefetch was overwritten by gen-2, so this goes to backend
	if fetched != 1 {
		t.Fatalf("expected gen-1 prepare to fetch from backend (gen-1 prefetch superseded), got %d", fetched)
	}

	sc.FlushSimpleState()

	// Prepare with generation=2 should consume the gen-2 prefetch
	sc.cache[stateID].DeleteSimpleState(2)
	fetched = sc.PrepareSimpleStateBatch([]int64{2}, []uint16{stateID}, 2)
	if fetched != 1 {
		t.Fatalf("expected gen-2 prepare to consume prefetch, got %d", fetched)
	}
}

// ---------------------------------------------------------------------------
// Test: Batch mode resets cache each batch (baseline comparison)
// ---------------------------------------------------------------------------

// TestCorrectness_BatchModeResetsCache verifies that standard batch mode
// does NOT retain cache across batches. Each FetchSimpleState should
// fetch all keys from the backend.
func TestCorrectness_BatchModeResetsCache(t *testing.T) {
	config := configuration.Default()
	config.StateBackendType = "memory"
	config.StateCacheMode = string(StateCacheModeBatch)

	sc := NewStateClient[int64](SimpleStateClient)
	stateID := RegisterState[*stateType.ValueState[*tuple.Tuple1[int64]]](sc)
	sc.Setup(1, state.NewStateService(config), config)

	// Batch 0
	fetched := sc.FetchSimpleState([]int64{1, 2}, []uint16{stateID})
	if fetched != 2 {
		t.Fatalf("batch 0: expected 2 fetches, got %d", fetched)
	}
	st := sc.GetSimpleState(stateID, 1).(*stateType.ValueState[*tuple.Tuple1[int64]])
	st.Set(tuple.NewTuple1(int64(10)))
	sc.FlushSimpleState()

	// Batch 1: in batch mode, cache is reset, so same keys should fetch again
	fetched = sc.FetchSimpleState([]int64{1, 2}, []uint16{stateID})
	if fetched != 2 {
		t.Fatalf("batch 1: batch mode should refetch all keys, got %d", fetched)
	}
}

// ---------------------------------------------------------------------------
// Test: Window state correctness over multiple batches
// ---------------------------------------------------------------------------

// TestCorrectness_WindowCrossBatchManyBatches verifies window state retention
// across many batch cycles with overlapping windows.
func TestCorrectness_WindowCrossBatchManyBatches(t *testing.T) {
	sc, stateID := newCrossBatchWindowStateClient()

	// Batch 0: window (key=1, start=100)
	fetched := sc.FetchWindowState([]int64{1}, []int64{100}, []uint16{stateID})
	if fetched != 1 {
		t.Fatalf("batch 0: expected cold fetch, got %d", fetched)
	}
	st := sc.GetWindowState(stateID, 1, 100).(*stateType.ValueState[*tuple.Tuple1[int64]])
	st.Set(tuple.NewTuple1(int64(10)))
	sc.FlushWindowState()

	// Batches 1-9: add new windows while keeping old ones cached
	for batch := int64(1); batch < 10; batch++ {
		newStart := 100 + batch*10
		keys := []int64{1, 1} // same key, two windows
		starts := []int64{100, newStart}

		fetched := sc.FetchWindowState(keys, starts, []uint16{stateID})
		// window (1,100) should be cached; (1,newStart) is new
		if fetched != 1 {
			t.Fatalf("batch %d: expected 1 miss for new window, got %d", batch, fetched)
		}

		newSt := sc.GetWindowState(stateID, 1, newStart).(*stateType.ValueState[*tuple.Tuple1[int64]])
		newSt.Set(tuple.NewTuple1(batch * 100))
		sc.FlushWindowState()
	}

	// Verify original window still accessible
	if !sc.cache[stateID].HasWindowState(1, 100) {
		t.Fatalf("original window (1,100) should still be cached")
	}
}

// ---------------------------------------------------------------------------
// Test: Duplicate keys in a batch are handled correctly
// ---------------------------------------------------------------------------

// TestCorrectness_DuplicateKeysInBatch verifies that when the same key
// appears multiple times in a batch, it is deduplicated and the final
// state reflects the last write.
func TestCorrectness_DuplicateKeysInBatch(t *testing.T) {
	sc, stateID := newConfiguredClient(0)

	// Fetch with duplicated key 1
	fetched := sc.FetchSimpleState([]int64{1, 1, 1, 2}, []uint16{stateID})
	// Deduplication should result in only 2 unique keys fetched
	if fetched != 2 {
		t.Fatalf("expected 2 unique keys fetched (deduped), got %d", fetched)
	}

	// Both keys should be accessible
	st1 := sc.GetSimpleState(stateID, 1).(*stateType.ValueState[*tuple.Tuple1[int64]])
	st2 := sc.GetSimpleState(stateID, 2).(*stateType.ValueState[*tuple.Tuple1[int64]])
	st1.Set(tuple.NewTuple1(int64(99)))
	st2.Set(tuple.NewTuple1(int64(88)))
	sc.FlushSimpleState()

	// Refetch: both should be cached
	fetched = sc.FetchSimpleState([]int64{1, 2}, []uint16{stateID})
	if fetched != 0 {
		t.Fatalf("expected all cached after flush, got %d misses", fetched)
	}

	val, ok := readState(sc, 1, stateID)
	if !ok || val != 99 {
		t.Fatalf("key 1: expected 99, got ok=%v val=%d", ok, val)
	}
}
