package stateClient

import (
	"testing"

	"github.com/CS-551/HoloStream/api/stateClient/stateType"
	"github.com/CS-551/HoloStream/api/tuple"
	"github.com/CS-551/HoloStream/internal/configuration"
	"github.com/CS-551/HoloStream/state"
)

func newCrossBatchSimpleStateClient() (*StateClient[int64], uint16) {
	config := configuration.Default()
	config.StateBackendType = "memory"
	config.StateCacheMode = string(StateCacheModeCrossBatch)
	config.CrossBatchCacheCapacity = 100
	config.CrossBatchEvictionPolicy = "lru"

	sc := NewStateClient[int64](SimpleStateClient)
	stateID := RegisterState[*stateType.ValueState[*tuple.Tuple1[int64]]](sc)
	sc.Setup(1, state.NewStateService(config), config)
	return sc, stateID
}

func newCrossBatchMultiSimpleStateClient() (*StateClient[int64], uint16, uint16) {
	config := configuration.Default()
	config.StateBackendType = "memory"
	config.StateCacheMode = string(StateCacheModeCrossBatch)

	sc := NewStateClient[int64](SimpleStateClient)
	stateID1 := RegisterState[*stateType.ValueState[*tuple.Tuple1[int64]]](sc)
	stateID2 := RegisterState[*stateType.ValueState[*tuple.Tuple1[int64]]](sc)
	sc.Setup(1, state.NewStateService(config), config)
	return sc, stateID1, stateID2
}

func newCrossBatchWindowStateClient() (*StateClient[int64], uint16) {
	config := configuration.Default()
	config.StateBackendType = "memory"
	config.StateCacheMode = string(StateCacheModeCrossBatch)

	sc := NewStateClient[int64](WindowStateClient)
	stateID := RegisterState[*stateType.ValueState[*tuple.Tuple1[int64]]](sc)
	sc.Setup(1, state.NewStateService(config), config)
	return sc, stateID
}

func newCrossBatchWindowStateClientWithCapacity(capacity int) (*StateClient[int64], uint16) {
	config := configuration.Default()
	config.StateBackendType = "memory"
	config.StateCacheMode = string(StateCacheModeCrossBatch)
	config.CrossBatchCacheCapacity = capacity
	config.CrossBatchEvictionPolicy = "lru"

	sc := NewStateClient[int64](WindowStateClient)
	stateID := RegisterState[*stateType.ValueState[*tuple.Tuple1[int64]]](sc)
	sc.Setup(1, state.NewStateService(config), config)
	return sc, stateID
}

func newCrossBatchWindowListStateClientWithCapacity(capacity int) (*StateClient[int64], uint16) {
	config := configuration.Default()
	config.StateBackendType = "memory"
	config.StateCacheMode = string(StateCacheModeCrossBatch)
	config.CrossBatchCacheCapacity = capacity
	config.CrossBatchEvictionPolicy = "lru"

	sc := NewStateClient[int64](WindowStateClient)
	stateID := RegisterState[*stateType.ListState[*tuple.Tuple1[int64]]](sc)
	sc.Setup(1, state.NewStateService(config), config)
	return sc, stateID
}

func newCrossBatchMultiWindowStateClient() (*StateClient[int64], uint16, uint16) {
	config := configuration.Default()
	config.StateBackendType = "memory"
	config.StateCacheMode = string(StateCacheModeCrossBatch)

	sc := NewStateClient[int64](WindowStateClient)
	stateID1 := RegisterState[*stateType.ValueState[*tuple.Tuple1[int64]]](sc)
	stateID2 := RegisterState[*stateType.ValueState[*tuple.Tuple1[int64]]](sc)
	sc.Setup(1, state.NewStateService(config), config)
	return sc, stateID1, stateID2
}

func TestCrossBatchSimpleStateEvictsDeletedKeys(t *testing.T) {
	sc, stateID := newCrossBatchSimpleStateClient()

	if fetched := sc.FetchSimpleState([]int64{1, 2}, []uint16{stateID}); fetched != 2 {
		t.Fatalf("expected 2 fetched keys on cold fetch, got %d", fetched)
	}

	state1 := sc.GetSimpleState(stateID, 1).(*stateType.ValueState[*tuple.Tuple1[int64]])
	state2 := sc.GetSimpleState(stateID, 2).(*stateType.ValueState[*tuple.Tuple1[int64]])
	state1.Set(tuple.NewTuple1(int64(11)))
	state2.Set(tuple.NewTuple1(int64(22)))
	sc.FlushSimpleState()

	if fetched := sc.FetchSimpleState([]int64{1, 2}, []uint16{stateID}); fetched != 0 {
		t.Fatalf("expected cached fetch for both keys, got %d backend fetches", fetched)
	}

	state1 = sc.GetSimpleState(stateID, 1).(*stateType.ValueState[*tuple.Tuple1[int64]])
	state1.Clear()
	sc.FlushSimpleState()

	if fetched := sc.FetchSimpleState([]int64{1, 2}, []uint16{stateID}); fetched != 1 {
		t.Fatalf("expected only deleted key to miss cache, got %d backend fetches", fetched)
	}

	state1 = sc.GetSimpleState(stateID, 1).(*stateType.ValueState[*tuple.Tuple1[int64]])
	if _, ok := state1.Get(); ok {
		t.Fatalf("expected deleted key to reload as empty state")
	}

	state2 = sc.GetSimpleState(stateID, 2).(*stateType.ValueState[*tuple.Tuple1[int64]])
	state2Val, ok := state2.Get()
	if !ok || state2Val.V1 != 22 {
		t.Fatalf("expected retained key to stay cached with value 22, got ok=%v value=%v", ok, state2Val)
	}
	if !sc.cache[stateID].HasSimpleState(2) {
		t.Fatalf("expected retained key to remain in cross-batch cache")
	}
}

func TestCrossBatchSimpleFetchMissesWhenAnyRequestedStateMissing(t *testing.T) {
	sc, stateID1, stateID2 := newCrossBatchMultiSimpleStateClient()
	stateIDs := []uint16{stateID1, stateID2}

	if fetched := sc.FetchSimpleState([]int64{1}, stateIDs); fetched != 2 {
		t.Fatalf("expected cold fetch for both simple states, got %d", fetched)
	}

	state1 := sc.GetSimpleState(stateID1, 1).(*stateType.ValueState[*tuple.Tuple1[int64]])
	state2 := sc.GetSimpleState(stateID2, 1).(*stateType.ValueState[*tuple.Tuple1[int64]])
	state1.Set(tuple.NewTuple1(int64(11)))
	state2.Set(tuple.NewTuple1(int64(22)))
	sc.FlushSimpleState()

	sc.cache[stateID2].DeleteSimpleState(1)
	if !sc.cache[stateID1].HasSimpleState(1) {
		t.Fatalf("expected first state to remain cached")
	}
	if sc.cache[stateID2].HasSimpleState(1) {
		t.Fatalf("expected second state to be removed from cache for asymmetric miss test")
	}

	if fetched := sc.FetchSimpleState([]int64{1}, stateIDs); fetched != 2 {
		t.Fatalf("expected refetch for key when one requested state is missing, got %d", fetched)
	}

	state1 = sc.GetSimpleState(stateID1, 1).(*stateType.ValueState[*tuple.Tuple1[int64]])
	state2 = sc.GetSimpleState(stateID2, 1).(*stateType.ValueState[*tuple.Tuple1[int64]])
	state1Val, ok1 := state1.Get()
	state2Val, ok2 := state2.Get()
	if !ok1 || state1Val.V1 != 11 {
		t.Fatalf("expected first state to remain available with value 11, got ok=%v value=%v", ok1, state1Val)
	}
	if !ok2 || state2Val.V1 != 22 {
		t.Fatalf("expected second state to be repopulated with value 22, got ok=%v value=%v", ok2, state2Val)
	}
	if !sc.cache[stateID2].HasSimpleState(1) {
		t.Fatalf("expected missing second state to be restored in cache")
	}
}

func TestCrossBatchWindowFetchPreservesExistingEntriesAcrossMisses(t *testing.T) {
	sc, stateID := newCrossBatchWindowStateClient()

	if fetched := sc.FetchWindowState([]int64{1}, []int64{10}, []uint16{stateID}); fetched != 1 {
		t.Fatalf("expected cold fetch for first window, got %d", fetched)
	}
	if !sc.cache[stateID].HasWindowState(1, 10) {
		t.Fatalf("expected first window to be cached after fetch")
	}

	if fetched := sc.FetchWindowState([]int64{2, 3}, []int64{20, 30}, []uint16{stateID}); fetched != 2 {
		t.Fatalf("expected cold fetch for new windows, got %d", fetched)
	}

	for _, pair := range []struct {
		key         int64
		windowStart int64
	}{
		{key: 1, windowStart: 10},
		{key: 2, windowStart: 20},
		{key: 3, windowStart: 30},
	} {
		if !sc.cache[stateID].HasWindowState(pair.key, pair.windowStart) {
			t.Fatalf("expected window key=%d start=%d to remain cached", pair.key, pair.windowStart)
		}
	}

	if fetched := sc.FetchWindowState([]int64{1, 2, 3}, []int64{10, 20, 30}, []uint16{stateID}); fetched != 0 {
		t.Fatalf("expected all windows to hit cross-batch cache, got %d backend fetches", fetched)
	}
}

func TestCrossBatchWindowStateEvictsDeletedWindows(t *testing.T) {
	sc, stateID := newCrossBatchWindowStateClient()

	if fetched := sc.FetchWindowState([]int64{1}, []int64{10}, []uint16{stateID}); fetched != 1 {
		t.Fatalf("expected cold fetch for first window, got %d", fetched)
	}

	state := sc.GetWindowState(stateID, 1, 10).(*stateType.ValueState[*tuple.Tuple1[int64]])
	state.Set(tuple.NewTuple1(int64(11)))
	sc.FlushWindowState()

	if fetched := sc.FetchWindowState([]int64{1}, []int64{10}, []uint16{stateID}); fetched != 0 {
		t.Fatalf("expected cached fetch before deletion, got %d backend fetches", fetched)
	}

	state = sc.GetWindowState(stateID, 1, 10).(*stateType.ValueState[*tuple.Tuple1[int64]])
	state.Clear()
	sc.FlushWindowState()

	if sc.cache[stateID].HasWindowState(1, 10) {
		t.Fatalf("expected deleted window to be evicted from cross-batch cache")
	}

	if fetched := sc.FetchWindowState([]int64{1}, []int64{10}, []uint16{stateID}); fetched != 1 {
		t.Fatalf("expected deleted window to miss cache and refetch, got %d backend fetches", fetched)
	}

	state = sc.GetWindowState(stateID, 1, 10).(*stateType.ValueState[*tuple.Tuple1[int64]])
	if _, ok := state.Get(); ok {
		t.Fatalf("expected deleted window to reload as empty state")
	}
}

func TestCrossBatchWindowStateMarksCleanAfterFlush(t *testing.T) {
	sc, stateID := newCrossBatchWindowStateClient()

	if fetched := sc.FetchWindowState([]int64{1}, []int64{10}, []uint16{stateID}); fetched != 1 {
		t.Fatalf("expected cold fetch for first window, got %d", fetched)
	}

	state := sc.GetWindowState(stateID, 1, 10).(*stateType.ValueState[*tuple.Tuple1[int64]])
	state.Set(tuple.NewTuple1(int64(11)))

	overwrites, merges, deletes := sc.FlushWindowState()
	if overwrites != 1 || merges != 0 || deletes != 0 {
		t.Fatalf("expected first flush to write one window, got overwrites=%d merges=%d deletes=%d", overwrites, merges, deletes)
	}

	overwrites, merges, deletes = sc.FlushWindowState()
	if overwrites != 0 || merges != 0 || deletes != 0 {
		t.Fatalf("expected second flush without mutations to be clean, got overwrites=%d merges=%d deletes=%d", overwrites, merges, deletes)
	}
}

func TestCrossBatchWindowDirtyEvictionFlushesUpdatedState(t *testing.T) {
	sc, stateID := newCrossBatchWindowStateClientWithCapacity(1)

	if fetched := sc.PrepareWindowStateBatch([]int64{1}, []int64{10}, []uint16{stateID}, 1); fetched != 1 {
		t.Fatalf("expected cold fetch for first window, got %d", fetched)
	}
	state1 := sc.GetWindowState(stateID, 1, 10).(*stateType.ValueState[*tuple.Tuple1[int64]])
	state1.Set(tuple.NewTuple1(int64(111)))

	if fetched := sc.PrepareWindowStateBatch([]int64{2}, []int64{20}, []uint16{stateID}, 2); fetched != 1 {
		t.Fatalf("expected cold fetch for second window, got %d", fetched)
	}
	if sc.cache[stateID].HasWindowState(1, 10) {
		t.Fatalf("expected dirty window 1@10 to be evicted from cache")
	}

	backendState := FetchDirectWindowState[*stateType.ValueState[*tuple.Tuple1[int64]]](sc, 1, 10, stateID)
	backendVal, ok := backendState.Get()
	if !ok || backendVal.V1 != 111 {
		t.Fatalf("expected evicted dirty window to flush value 111, got ok=%v value=%v", ok, backendVal)
	}

	overwrites, merges, deletes := sc.FlushWindowState()
	if overwrites != 0 || merges != 0 || deletes != 0 {
		t.Fatalf("expected active batch flush to stay clean after eviction, got overwrites=%d merges=%d deletes=%d", overwrites, merges, deletes)
	}
}

func TestCrossBatchWindowDirtyEvictionFlushesDeletedState(t *testing.T) {
	sc, stateID := newCrossBatchWindowStateClientWithCapacity(1)

	if fetched := sc.PrepareWindowStateBatch([]int64{1}, []int64{10}, []uint16{stateID}, 1); fetched != 1 {
		t.Fatalf("expected cold fetch for first window, got %d", fetched)
	}
	state1 := sc.GetWindowState(stateID, 1, 10).(*stateType.ValueState[*tuple.Tuple1[int64]])
	state1.Set(tuple.NewTuple1(int64(111)))
	sc.FlushWindowState()

	if fetched := sc.PrepareWindowStateBatch([]int64{1}, []int64{10}, []uint16{stateID}, 2); fetched != 0 {
		t.Fatalf("expected cached fetch for seeded window, got %d", fetched)
	}
	state1 = sc.GetWindowState(stateID, 1, 10).(*stateType.ValueState[*tuple.Tuple1[int64]])
	state1.Clear()

	if fetched := sc.PrepareWindowStateBatch([]int64{2}, []int64{20}, []uint16{stateID}, 3); fetched != 1 {
		t.Fatalf("expected cold fetch for second window, got %d", fetched)
	}

	deleted := FetchDirectWindowState[*stateType.ValueState[*tuple.Tuple1[int64]]](sc, 1, 10, stateID)
	if _, ok := deleted.Get(); ok {
		t.Fatalf("expected deleted window to be removed from backend on eviction")
	}
}

func TestCrossBatchWindowDirtyEvictionFlushesAppendedState(t *testing.T) {
	sc, stateID := newCrossBatchWindowListStateClientWithCapacity(1)

	if fetched := sc.PrepareWindowStateBatch([]int64{1}, []int64{10}, []uint16{stateID}, 1); fetched != 1 {
		t.Fatalf("expected cold fetch for first window, got %d", fetched)
	}
	state1 := sc.GetWindowState(stateID, 1, 10).(*stateType.ListState[*tuple.Tuple1[int64]])
	state1.Add(tuple.NewTuple1(int64(111)))

	if fetched := sc.PrepareWindowStateBatch([]int64{2}, []int64{20}, []uint16{stateID}, 2); fetched != 1 {
		t.Fatalf("expected cold fetch for second window, got %d", fetched)
	}

	backendState := FetchDirectWindowState[*stateType.ListState[*tuple.Tuple1[int64]]](sc, 1, 10, stateID)
	values := backendState.Get()
	if len(values) != 1 || values[0].V1 != 111 {
		t.Fatalf("expected appended window eviction to merge value 111, got %v", values)
	}
}

func TestWindowPrefetchReconcileFlushesDirtyEviction(t *testing.T) {
	sc, stateID := newCrossBatchWindowStateClientWithCapacity(1)

	if fetched := sc.PrepareWindowStateBatch([]int64{1}, []int64{10}, []uint16{stateID}, 1); fetched != 1 {
		t.Fatalf("expected cold fetch for first window, got %d", fetched)
	}
	state1 := sc.GetWindowState(stateID, 1, 10).(*stateType.ValueState[*tuple.Tuple1[int64]])
	state1.Set(tuple.NewTuple1(int64(111)))

	sc.PrefetchWindowStateBatch([]int64{2}, []int64{20}, []uint16{stateID}, 2)
	if fetched := sc.PrepareWindowStateBatch([]int64{2}, []int64{20}, []uint16{stateID}, 2); fetched != 1 {
		t.Fatalf("expected prepare to consume one prefetched window, got %d", fetched)
	}

	backendState := FetchDirectWindowState[*stateType.ValueState[*tuple.Tuple1[int64]]](sc, 1, 10, stateID)
	backendVal, ok := backendState.Get()
	if !ok || backendVal.V1 != 111 {
		t.Fatalf("expected reconcile eviction to flush value 111, got ok=%v value=%v", ok, backendVal)
	}
}

func TestCrossBatchWindowFetchMissesWhenAnyRequestedStateMissing(t *testing.T) {
	sc, stateID1, stateID2 := newCrossBatchMultiWindowStateClient()
	stateIDs := []uint16{stateID1, stateID2}

	if fetched := sc.FetchWindowState([]int64{1}, []int64{10}, stateIDs); fetched != 2 {
		t.Fatalf("expected cold fetch for both window states, got %d", fetched)
	}

	state1 := sc.GetWindowState(stateID1, 1, 10).(*stateType.ValueState[*tuple.Tuple1[int64]])
	state2 := sc.GetWindowState(stateID2, 1, 10).(*stateType.ValueState[*tuple.Tuple1[int64]])
	state1.Set(tuple.NewTuple1(int64(11)))
	state2.Set(tuple.NewTuple1(int64(22)))
	sc.FlushWindowState()

	sc.cache[stateID2].DeleteWindowState(1, 10)
	if !sc.cache[stateID1].HasWindowState(1, 10) {
		t.Fatalf("expected first state to remain cached")
	}
	if sc.cache[stateID2].HasWindowState(1, 10) {
		t.Fatalf("expected second state to be removed from cache for asymmetric miss test")
	}

	if fetched := sc.FetchWindowState([]int64{1}, []int64{10}, stateIDs); fetched != 2 {
		t.Fatalf("expected refetch for pair when one requested state is missing, got %d", fetched)
	}

	state1 = sc.GetWindowState(stateID1, 1, 10).(*stateType.ValueState[*tuple.Tuple1[int64]])
	state2 = sc.GetWindowState(stateID2, 1, 10).(*stateType.ValueState[*tuple.Tuple1[int64]])
	state1Val, ok1 := state1.Get()
	state2Val, ok2 := state2.Get()
	if !ok1 || state1Val.V1 != 11 {
		t.Fatalf("expected first state to remain available with value 11, got ok=%v value=%v", ok1, state1Val)
	}
	if !ok2 || state2Val.V1 != 22 {
		t.Fatalf("expected second state to be repopulated with value 22, got ok=%v value=%v", ok2, state2Val)
	}
	if !sc.cache[stateID2].HasWindowState(1, 10) {
		t.Fatalf("expected missing second state to be restored in cache")
	}
}

func TestWindowPrefetchPrepareConsumesExactMatch(t *testing.T) {
	sc, stateID := newCrossBatchWindowStateClient()

	if fetched := sc.FetchWindowState([]int64{1, 2}, []int64{10, 20}, []uint16{stateID}); fetched != 2 {
		t.Fatalf("expected cold fetch for backend seed, got %d", fetched)
	}
	state1 := sc.GetWindowState(stateID, 1, 10).(*stateType.ValueState[*tuple.Tuple1[int64]])
	state2 := sc.GetWindowState(stateID, 2, 20).(*stateType.ValueState[*tuple.Tuple1[int64]])
	state1.Set(tuple.NewTuple1(int64(11)))
	state2.Set(tuple.NewTuple1(int64(22)))
	sc.FlushWindowState()
	sc.cache[stateID].DeleteWindowState(1, 10)
	sc.cache[stateID].DeleteWindowState(2, 20)

	sc.PrefetchWindowStateBatch([]int64{1, 2}, []int64{10, 20}, []uint16{stateID}, 1)
	if fetched := sc.PrepareWindowStateBatch([]int64{1, 2}, []int64{10, 20}, []uint16{stateID}, 1); fetched != 2 {
		t.Fatalf("expected prepare to consume 2 prefetched windows, got %d", fetched)
	}

	state1 = sc.GetWindowState(stateID, 1, 10).(*stateType.ValueState[*tuple.Tuple1[int64]])
	state2 = sc.GetWindowState(stateID, 2, 20).(*stateType.ValueState[*tuple.Tuple1[int64]])
	state1Val, ok1 := state1.Get()
	state2Val, ok2 := state2.Get()
	if !ok1 || state1Val.V1 != 11 {
		t.Fatalf("expected prefetched window 1@10 value 11, got ok=%v value=%v", ok1, state1Val)
	}
	if !ok2 || state2Val.V1 != 22 {
		t.Fatalf("expected prefetched window 2@20 value 22, got ok=%v value=%v", ok2, state2Val)
	}

	overwrites, merges, deletes := sc.FlushWindowState()
	if overwrites != 0 || merges != 0 || deletes != 0 {
		t.Fatalf("expected clean flush after consuming prefetched windows, got overwrites=%d merges=%d deletes=%d", overwrites, merges, deletes)
	}
}

func TestWindowPrefetchDoesNotOverrideActiveFlushContext(t *testing.T) {
	sc, stateID := newCrossBatchWindowStateClient()

	if fetched := sc.FetchWindowState([]int64{1, 2}, []int64{10, 20}, []uint16{stateID}); fetched != 2 {
		t.Fatalf("expected cold fetch for backend seed, got %d", fetched)
	}
	state1 := sc.GetWindowState(stateID, 1, 10).(*stateType.ValueState[*tuple.Tuple1[int64]])
	state2 := sc.GetWindowState(stateID, 2, 20).(*stateType.ValueState[*tuple.Tuple1[int64]])
	state1.Set(tuple.NewTuple1(int64(10)))
	state2.Set(tuple.NewTuple1(int64(20)))
	sc.FlushWindowState()

	if fetched := sc.PrepareWindowStateBatch([]int64{1}, []int64{10}, []uint16{stateID}, 1); fetched != 0 {
		t.Fatalf("expected cached prepare for active window batch, got %d backend fetches", fetched)
	}
	activeState := sc.GetWindowState(stateID, 1, 10).(*stateType.ValueState[*tuple.Tuple1[int64]])
	activeState.Set(tuple.NewTuple1(int64(99)))

	sc.PrefetchWindowStateBatch([]int64{2}, []int64{20}, []uint16{stateID}, 2)
	sc.cache[stateID].DeleteWindowState(2, 20)

	overwrites, merges, deletes := sc.FlushWindowState()
	if overwrites != 1 || merges != 0 || deletes != 0 {
		t.Fatalf("expected active flush to write only window 1@10, got overwrites=%d merges=%d deletes=%d", overwrites, merges, deletes)
	}

	backendState1 := FetchDirectWindowState[*stateType.ValueState[*tuple.Tuple1[int64]]](sc, 1, 10, stateID)
	backendVal1, ok1 := backendState1.Get()
	if !ok1 || backendVal1.V1 != 99 {
		t.Fatalf("expected backend window 1@10 to be updated to 99, got ok=%v value=%v", ok1, backendVal1)
	}

	if fetched := sc.PrepareWindowStateBatch([]int64{2}, []int64{20}, []uint16{stateID}, 2); fetched != 1 {
		t.Fatalf("expected exact-match prepare to consume prefetched window 2@20, got %d", fetched)
	}
	preparedState := sc.GetWindowState(stateID, 2, 20).(*stateType.ValueState[*tuple.Tuple1[int64]])
	preparedVal, ok2 := preparedState.Get()
	if !ok2 || preparedVal.V1 != 20 {
		t.Fatalf("expected prefetched window 2@20 value 20, got ok=%v value=%v", ok2, preparedVal)
	}
}

func TestWindowDeleteManyUsesActiveContext(t *testing.T) {
	sc, stateID := newCrossBatchWindowStateClient()

	if fetched := sc.PrepareWindowStateBatch([]int64{1, 2}, []int64{10, 20}, []uint16{stateID}, 0); fetched != 2 {
		t.Fatalf("expected ad hoc prepare to fetch two windows, got %d", fetched)
	}
	state1 := sc.GetWindowState(stateID, 1, 10).(*stateType.ValueState[*tuple.Tuple1[int64]])
	state2 := sc.GetWindowState(stateID, 2, 20).(*stateType.ValueState[*tuple.Tuple1[int64]])
	state1.Set(tuple.NewTuple1(int64(11)))
	state2.Set(tuple.NewTuple1(int64(22)))
	sc.FlushWindowState()

	if fetched := sc.PrepareWindowStateBatch([]int64{1, 2}, []int64{10, 20}, []uint16{stateID}, 0); fetched != 0 {
		t.Fatalf("expected cached prepare for delete context, got %d", fetched)
	}
	pairs := map[KeyAndStartTime[int64]]struct{}{{Key: 1, StartTime: 10}: {}}
	sc.DeleteManyAndFlush(pairs)

	if sc.cache[stateID].HasWindowState(1, 10) {
		t.Fatalf("expected deleted active-context window to be evicted from cache")
	}
	if !sc.cache[stateID].HasWindowState(2, 20) {
		t.Fatalf("expected non-deleted window to remain cached")
	}
	deleted := FetchDirectWindowState[*stateType.ValueState[*tuple.Tuple1[int64]]](sc, 1, 10, stateID)
	if _, ok := deleted.Get(); ok {
		t.Fatalf("expected deleted window to be removed from backend")
	}
	retained := FetchDirectWindowState[*stateType.ValueState[*tuple.Tuple1[int64]]](sc, 2, 20, stateID)
	retainedVal, ok := retained.Get()
	if !ok || retainedVal.V1 != 22 {
		t.Fatalf("expected non-deleted window to remain in backend with value 22, got ok=%v value=%v", ok, retainedVal)
	}
}

func TestSimplePrefetchPrepareConsumesExactMatch(t *testing.T) {
	sc, stateID := newCrossBatchSimpleStateClient()

	if fetched := sc.FetchSimpleState([]int64{1, 2}, []uint16{stateID}); fetched != 2 {
		t.Fatalf("expected cold fetch for backend seed, got %d", fetched)
	}
	state1 := sc.GetSimpleState(stateID, 1).(*stateType.ValueState[*tuple.Tuple1[int64]])
	state2 := sc.GetSimpleState(stateID, 2).(*stateType.ValueState[*tuple.Tuple1[int64]])
	state1.Set(tuple.NewTuple1(int64(11)))
	state2.Set(tuple.NewTuple1(int64(22)))
	sc.FlushSimpleState()
	sc.cache[stateID].DeleteSimpleState(1)
	sc.cache[stateID].DeleteSimpleState(2)

	sc.PrefetchSimpleStateBatch([]int64{1, 2}, []uint16{stateID}, 1)
	if fetched := sc.PrepareSimpleStateBatch([]int64{1, 2}, []uint16{stateID}, 1); fetched != 2 {
		t.Fatalf("expected prepare to consume 2 prefetched values, got %d", fetched)
	}

	state1 = sc.GetSimpleState(stateID, 1).(*stateType.ValueState[*tuple.Tuple1[int64]])
	state2 = sc.GetSimpleState(stateID, 2).(*stateType.ValueState[*tuple.Tuple1[int64]])
	state1Val, ok1 := state1.Get()
	state2Val, ok2 := state2.Get()
	if !ok1 || state1Val.V1 != 11 {
		t.Fatalf("expected prefetched key 1 value 11, got ok=%v value=%v", ok1, state1Val)
	}
	if !ok2 || state2Val.V1 != 22 {
		t.Fatalf("expected prefetched key 2 value 22, got ok=%v value=%v", ok2, state2Val)
	}

	overwrites, merges, deletes := sc.FlushSimpleState()
	if overwrites != 0 || merges != 0 || deletes != 0 {
		t.Fatalf("expected clean flush after consuming prefetched values, got overwrites=%d merges=%d deletes=%d", overwrites, merges, deletes)
	}
}

func TestSimplePrefetchDoesNotOverrideActiveFlushContext(t *testing.T) {
	sc, stateID := newCrossBatchSimpleStateClient()

	if fetched := sc.FetchSimpleState([]int64{1, 2}, []uint16{stateID}); fetched != 2 {
		t.Fatalf("expected cold fetch for backend seed, got %d", fetched)
	}
	state1 := sc.GetSimpleState(stateID, 1).(*stateType.ValueState[*tuple.Tuple1[int64]])
	state2 := sc.GetSimpleState(stateID, 2).(*stateType.ValueState[*tuple.Tuple1[int64]])
	state1.Set(tuple.NewTuple1(int64(10)))
	state2.Set(tuple.NewTuple1(int64(20)))
	sc.FlushSimpleState()

	if fetched := sc.PrepareSimpleStateBatch([]int64{1}, []uint16{stateID}, 1); fetched != 0 {
		t.Fatalf("expected cached prepare for active batch, got %d backend fetches", fetched)
	}
	activeState := sc.GetSimpleState(stateID, 1).(*stateType.ValueState[*tuple.Tuple1[int64]])
	activeState.Set(tuple.NewTuple1(int64(99)))

	sc.PrefetchSimpleStateBatch([]int64{2}, []uint16{stateID}, 2)
	sc.cache[stateID].DeleteSimpleState(2)

	overwrites, merges, deletes := sc.FlushSimpleState()
	if overwrites != 1 || merges != 0 || deletes != 0 {
		t.Fatalf("expected active flush to write only key 1, got overwrites=%d merges=%d deletes=%d", overwrites, merges, deletes)
	}

	backendState1 := FetchDirectSimpleState[*stateType.ValueState[*tuple.Tuple1[int64]]](sc, 1, stateID)
	backendVal1, ok1 := backendState1.Get()
	if !ok1 || backendVal1.V1 != 99 {
		t.Fatalf("expected backend key 1 to be updated to 99, got ok=%v value=%v", ok1, backendVal1)
	}

	if fetched := sc.PrepareSimpleStateBatch([]int64{2}, []uint16{stateID}, 2); fetched != 1 {
		t.Fatalf("expected exact-match prepare to consume prefetched key 2, got %d", fetched)
	}
	preparedState := sc.GetSimpleState(stateID, 2).(*stateType.ValueState[*tuple.Tuple1[int64]])
	preparedVal, ok2 := preparedState.Get()
	if !ok2 || preparedVal.V1 != 20 {
		t.Fatalf("expected prefetched key 2 value 20, got ok=%v value=%v", ok2, preparedVal)
	}
}
