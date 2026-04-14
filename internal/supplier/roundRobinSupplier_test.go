package supplier

import (
	"testing"
	"time"

	"github.com/CS-551/HoloStream/api/tuple"
	"github.com/CS-551/HoloStream/internal/buffer"
	"github.com/CS-551/HoloStream/internal/configuration"
	"github.com/CS-551/HoloStream/internal/network"
	"github.com/CS-551/HoloStream/internal/utils"
	"github.com/CS-551/HoloStream/metric"
)

func TestRoundRobinSubSupplierPeekIsObservational(t *testing.T) {
	config := configuration.Default()
	rss := NewRoundRobinSubSupplier[*tuple.Tuple1[int]]("upstream")
	rss.Setup()

	firstBatch := newTestBatch(1)
	secondBatch := newTestBatch(2)
	rss.Upstreams = []*network.Upstream[*tuple.Tuple1[int]]{
		newBufferedUpstream(config, firstBatch),
		newBufferedUpstream(config, secondBatch),
	}
	rss.NextUpstreamIdx = -1

	peek1, ok := rss.PeekWorkUnit()
	if !ok {
		t.Fatal("expected first peek to find a work unit")
	}
	peek2, ok := rss.PeekWorkUnit()
	if !ok {
		t.Fatal("expected second peek to find a work unit")
	}
	if peek1 != firstBatch || peek2 != firstBatch {
		t.Fatal("expected repeated peeks to return the same next work unit")
	}
	if rss.NextUpstreamIdx != -1 {
		t.Fatalf("expected peek to preserve NextUpstreamIdx, got %d", rss.NextUpstreamIdx)
	}

	got, ok := rss.GetWorkUnit()
	if !ok {
		t.Fatal("expected get to find a work unit after peek")
	}
	if got != firstBatch {
		t.Fatal("expected get after peek to return the same next work unit")
	}
	if rss.NextUpstreamIdx != 0 {
		t.Fatalf("expected get to advance NextUpstreamIdx to consumed upstream, got %d", rss.NextUpstreamIdx)
	}

	next, ok := rss.GetWorkUnit()
	if !ok {
		t.Fatal("expected second get to find remaining work unit")
	}
	if next != secondBatch {
		t.Fatal("expected remaining work unit to preserve round-robin order")
	}
}

func TestRoundRobinSupplierPeekIsObservational(t *testing.T) {
	config := configuration.Default()
	mc := metric.NewMetricCollector(time.Second, "", false, false, "test")

	leftBatch := newTestBatch(1)
	rightBatch := newTestBatch(2)

	left := NewRoundRobinSubSupplier[*tuple.Tuple1[int]]("left")
	left.Setup()
	left.Upstreams = []*network.Upstream[*tuple.Tuple1[int]]{newBufferedUpstream(config, leftBatch)}
	left.NextUpstreamIdx = -1

	right := NewRoundRobinSubSupplier[*tuple.Tuple1[int]]("right")
	right.Setup()

	rs := NewRoundRobinSupplier("op", 2)
	rs.AddSubSupplier(left)
	rs.AddSubSupplier(right)
	setup := configurationSetup(config, mc, 2)
	rs.Setup(setup)
	left.Upstreams = []*network.Upstream[*tuple.Tuple1[int]]{newBufferedUpstream(config, leftBatch)}
	left.NextUpstreamIdx = -1
	right.Upstreams = []*network.Upstream[*tuple.Tuple1[int]]{newBufferedUpstream(config, rightBatch)}
	right.NextUpstreamIdx = -1

	peekWork1, peekName1 := rs.PeekWorkUnit()
	if peekWork1 == nil || peekName1 == "" {
		t.Fatal("expected first peek to find a work unit")
	}
	peekWork2, peekName2 := rs.PeekWorkUnit()
	if peekWork2 == nil || peekName2 == "" {
		t.Fatal("expected second peek to find a work unit")
	}
	if peekWork1 != peekWork2 || peekName1 != peekName2 {
		t.Fatal("expected repeated peeks to return the same supplier result")
	}
	if rs.NextSubSupplierIdx != -1 {
		t.Fatalf("expected peek to preserve NextSubSupplierIdx, got %d", rs.NextSubSupplierIdx)
	}

	gotWork, gotName := rs.GetWorkUnit()
	if gotWork == nil || gotName == "" {
		t.Fatal("expected get to find a work unit after peek")
	}
	if gotWork != peekWork1 || gotName != peekName1 {
		t.Fatal("expected get after peek to return the same work unit and supplier")
	}
}

func newBufferedUpstream(
	config *configuration.Configuration,
	workUnits ...buffer.WorkUnit,
) *network.Upstream[*tuple.Tuple1[int]] {
	inputBuffer := buffer.NewInputRingBuffer[*tuple.Tuple1[int]](config)
	for _, workUnit := range workUnits {
		if ok := inputBuffer.Enqueue(workUnit); !ok {
			panic("failed to enqueue test work unit")
		}
	}
	return &network.Upstream[*tuple.Tuple1[int]]{InputBuffer: inputBuffer, WM: buffer.NewWatermark(-1)}
}

func newTestBatch(value int) *buffer.Batch[*tuple.Tuple1[int]] {
	batch := buffer.AllocateOutputBatch[*tuple.Tuple1[int]]()
	batch.AddRecord(tuple.NewTuple1(value), 0)
	return batch
}

func configurationSetup(
	config *configuration.Configuration,
	mc *metric.MetricCollector,
	expectNumUpstream int,
) *utils.OperatorSetupParas {
	return &utils.OperatorSetupParas{
		Config:            config,
		MetricCollector:   mc,
		ExpectNumUpstream: expectNumUpstream,
	}
}
