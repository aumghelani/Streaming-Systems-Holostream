package stateClient

import (
	"testing"

	"github.com/CS-551/HoloStream/api/stateClient/stateType"
	"github.com/CS-551/HoloStream/api/tuple"
)

func TestPrefetchSimpleKeepsCacheUnchanged(t *testing.T) {
	sc, stateID := newCrossBatchSimpleStateClient()

	sc.FetchSimpleState([]int64{1}, []uint16{stateID})
	s := sc.GetSimpleState(stateID, 1).(*stateType.ValueState[*tuple.Tuple1[int64]])
	s.Set(tuple.NewTuple1(int64(100)))
	sc.FlushSimpleState()

	sc.FetchSimpleState([]int64{1, 2}, []uint16{stateID})
	s1 := sc.GetSimpleState(stateID, 1).(*stateType.ValueState[*tuple.Tuple1[int64]])
	s2 := sc.GetSimpleState(stateID, 2).(*stateType.ValueState[*tuple.Tuple1[int64]])
	s1.Set(tuple.NewTuple1(int64(200)))
	s2.Set(tuple.NewTuple1(int64(300)))
	sc.FlushSimpleState()

	if !sc.cache[stateID].HasSimpleState(1) {
		t.Fatal("key 1 should be in cache after flush")
	}
	if !sc.cache[stateID].HasSimpleState(2) {
		t.Fatal("key 2 should be in cache after flush")
	}

	sc.PrefetchSimpleStateBatch([]int64{1, 2}, []uint16{stateID}, 1)

	if !sc.cache[stateID].HasSimpleState(1) {
		t.Fatal("prefetch should not clear cache - key 1 should still be there")
	}
	if !sc.cache[stateID].HasSimpleState(2) {
		t.Fatal("prefetch should not clear cache - key 2 should still be there")
	}
}

func TestPrefetchSimpleDoesNotOverwriteExistingCacheOnPrepare(t *testing.T) {
	sc, stateID := newCrossBatchSimpleStateClient()

	sc.FetchSimpleState([]int64{1, 2}, []uint16{stateID})
	s1 := sc.GetSimpleState(stateID, 1).(*stateType.ValueState[*tuple.Tuple1[int64]])
	s2 := sc.GetSimpleState(stateID, 2).(*stateType.ValueState[*tuple.Tuple1[int64]])
	s1.Set(tuple.NewTuple1(int64(100)))
	s2.Set(tuple.NewTuple1(int64(200)))
	sc.FlushSimpleState()

	s1 = sc.GetSimpleState(stateID, 1).(*stateType.ValueState[*tuple.Tuple1[int64]])
	s1.Set(tuple.NewTuple1(int64(999)))

	sc.PrefetchSimpleStateBatch([]int64{1, 2}, []uint16{stateID}, 1)
	sc.PrepareSimpleStateBatch([]int64{1, 2}, []uint16{stateID}, 1)

	s1 = sc.GetSimpleState(stateID, 1).(*stateType.ValueState[*tuple.Tuple1[int64]])
	s2 = sc.GetSimpleState(stateID, 2).(*stateType.ValueState[*tuple.Tuple1[int64]])

	v1, ok1 := s1.Get()
	if !ok1 || v1.V1 != 999 {
		t.Fatalf("key 1 should keep value 999 (was modified after fetch), got ok=%v value=%v", ok1, v1)
	}

	v2, ok2 := s2.Get()
	if !ok2 || v2.V1 != 200 {
		t.Fatalf("key 2 should have value 200 (from backend), got ok=%v value=%v", ok2, v2)
	}
}

func TestPrefetchWindowKeepsCacheUnchanged(t *testing.T) {
	sc, stateID := newCrossBatchWindowStateClient()

	sc.FetchWindowState([]int64{1}, []int64{10}, []uint16{stateID})
	s := sc.GetWindowState(stateID, 1, 10).(*stateType.ValueState[*tuple.Tuple1[int64]])
	s.Set(tuple.NewTuple1(int64(100)))
	sc.FlushWindowState()

	sc.FetchWindowState([]int64{1, 2}, []int64{10, 20}, []uint16{stateID})
	s1 := sc.GetWindowState(stateID, 1, 10).(*stateType.ValueState[*tuple.Tuple1[int64]])
	s2 := sc.GetWindowState(stateID, 2, 20).(*stateType.ValueState[*tuple.Tuple1[int64]])
	s1.Set(tuple.NewTuple1(int64(200)))
	s2.Set(tuple.NewTuple1(int64(300)))
	sc.FlushWindowState()

	if !sc.cache[stateID].HasWindowState(1, 10) {
		t.Fatal("window 1@10 should be in cache after flush")
	}
	if !sc.cache[stateID].HasWindowState(2, 20) {
		t.Fatal("window 2@20 should be in cache after flush")
	}

	sc.PrefetchWindowStateBatch([]int64{1, 2}, []int64{10, 20}, []uint16{stateID}, 1)

	if !sc.cache[stateID].HasWindowState(1, 10) {
		t.Fatal("prefetch should not clear cache - window 1@10 should still be there")
	}
	if !sc.cache[stateID].HasWindowState(2, 20) {
		t.Fatal("prefetch should not clear cache - window 2@20 should still be there")
	}
}

func TestPrefetchWindowDoesNotOverwriteExistingCacheOnPrepare(t *testing.T) {
	sc, stateID := newCrossBatchWindowStateClient()

	sc.FetchWindowState([]int64{1, 2}, []int64{10, 20}, []uint16{stateID})
	s1 := sc.GetWindowState(stateID, 1, 10).(*stateType.ValueState[*tuple.Tuple1[int64]])
	s2 := sc.GetWindowState(stateID, 2, 20).(*stateType.ValueState[*tuple.Tuple1[int64]])
	s1.Set(tuple.NewTuple1(int64(100)))
	s2.Set(tuple.NewTuple1(int64(200)))
	sc.FlushWindowState()

	s1 = sc.GetWindowState(stateID, 1, 10).(*stateType.ValueState[*tuple.Tuple1[int64]])
	s1.Set(tuple.NewTuple1(int64(999)))

	sc.PrefetchWindowStateBatch([]int64{1, 2}, []int64{10, 20}, []uint16{stateID}, 1)
	sc.PrepareWindowStateBatch([]int64{1, 2}, []int64{10, 20}, []uint16{stateID}, 1)

	s1 = sc.GetWindowState(stateID, 1, 10).(*stateType.ValueState[*tuple.Tuple1[int64]])
	s2 = sc.GetWindowState(stateID, 2, 20).(*stateType.ValueState[*tuple.Tuple1[int64]])

	v1, ok1 := s1.Get()
	if !ok1 || v1.V1 != 999 {
		t.Fatalf("window 1@10 should keep value 999 (was modified after fetch), got ok=%v value=%v", ok1, v1)
	}

	v2, ok2 := s2.Get()
	if !ok2 || v2.V1 != 200 {
		t.Fatalf("window 2@20 should have value 200 (from backend), got ok=%v value=%v", ok2, v2)
	}
}

func TestPrefetchSimpleOnlyFetchesMissingKeys(t *testing.T) {
	sc, stateID := newCrossBatchSimpleStateClient()

	sc.FetchSimpleState([]int64{1}, []uint16{stateID})
	s := sc.GetSimpleState(stateID, 1).(*stateType.ValueState[*tuple.Tuple1[int64]])
	s.Set(tuple.NewTuple1(int64(100)))
	sc.FlushSimpleState()

	sc.FetchSimpleState([]int64{1, 2}, []uint16{stateID})
	s1 := sc.GetSimpleState(stateID, 1).(*stateType.ValueState[*tuple.Tuple1[int64]])
	s2 := sc.GetSimpleState(stateID, 2).(*stateType.ValueState[*tuple.Tuple1[int64]])
	s1.Set(tuple.NewTuple1(int64(111)))
	s2.Set(tuple.NewTuple1(int64(222)))
	sc.FlushSimpleState()

	sc.PrepareSimpleStateBatch([]int64{1, 2, 3}, []uint16{stateID}, 1)
	s1 = sc.GetSimpleState(stateID, 1).(*stateType.ValueState[*tuple.Tuple1[int64]])
	s2 = sc.GetSimpleState(stateID, 2).(*stateType.ValueState[*tuple.Tuple1[int64]])
	s3 := sc.GetSimpleState(stateID, 3).(*stateType.ValueState[*tuple.Tuple1[int64]])

	v1, ok1 := s1.Get()
	if !ok1 || v1.V1 != 111 {
		t.Fatalf("key 1 should have value 111, got ok=%v value=%v", ok1, v1)
	}

	v2, ok2 := s2.Get()
	if !ok2 || v2.V1 != 222 {
		t.Fatalf("key 2 should have value 222, got ok=%v value=%v", ok2, v2)
	}

	_, ok3 := s3.Get()
	if ok3 {
		t.Fatal("key 3 should be empty (was never set)")
	}
}

func TestPrefetchWindowOnlyFetchesMissingWindows(t *testing.T) {
	sc, stateID := newCrossBatchWindowStateClient()

	sc.FetchWindowState([]int64{1}, []int64{10}, []uint16{stateID})
	s := sc.GetWindowState(stateID, 1, 10).(*stateType.ValueState[*tuple.Tuple1[int64]])
	s.Set(tuple.NewTuple1(int64(100)))
	sc.FlushWindowState()

	sc.FetchWindowState([]int64{1, 2}, []int64{10, 20}, []uint16{stateID})
	s1 := sc.GetWindowState(stateID, 1, 10).(*stateType.ValueState[*tuple.Tuple1[int64]])
	s2 := sc.GetWindowState(stateID, 2, 20).(*stateType.ValueState[*tuple.Tuple1[int64]])
	s1.Set(tuple.NewTuple1(int64(111)))
	s2.Set(tuple.NewTuple1(int64(222)))
	sc.FlushWindowState()

	sc.PrepareWindowStateBatch([]int64{1, 2, 3}, []int64{10, 20, 30}, []uint16{stateID}, 1)
	s1 = sc.GetWindowState(stateID, 1, 10).(*stateType.ValueState[*tuple.Tuple1[int64]])
	s2 = sc.GetWindowState(stateID, 2, 20).(*stateType.ValueState[*tuple.Tuple1[int64]])
	s3 := sc.GetWindowState(stateID, 3, 30).(*stateType.ValueState[*tuple.Tuple1[int64]])

	v1, ok1 := s1.Get()
	if !ok1 || v1.V1 != 111 {
		t.Fatalf("window 1@10 should have value 111, got ok=%v value=%v", ok1, v1)
	}

	v2, ok2 := s2.Get()
	if !ok2 || v2.V1 != 222 {
		t.Fatalf("window 2@20 should have value 222, got ok=%v value=%v", ok2, v2)
	}

	_, ok3 := s3.Get()
	if ok3 {
		t.Fatal("window 3@30 should be empty (was never set)")
	}
}
