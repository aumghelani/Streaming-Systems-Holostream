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

	sc := NewStateClient[int64](SimpleStateClient)
	stateID := RegisterState[*stateType.ValueState[*tuple.Tuple1[int64]]](sc)
	sc.Setup(1, state.NewStateService(config), config)
	return sc, stateID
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
