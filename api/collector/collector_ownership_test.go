package collector

import (
	"testing"

	ka "github.com/CS-551/HoloStream/api/keyAssigner"
	"github.com/CS-551/HoloStream/api/tuple"
	"github.com/CS-551/HoloStream/internal/buffer"
	"github.com/CS-551/HoloStream/internal/configuration"
	pb "github.com/CS-551/HoloStream/internal/grpc"
	"github.com/CS-551/HoloStream/internal/keyby"
	"github.com/CS-551/HoloStream/internal/network"
)

func TestRoundRobinCollectorEmitCopiesBufferedRecord(t *testing.T) {
	collector := NewRoundRobinCollector[*tuple.Tuple2[int64, int64]]("rr")
	collector.Config = configuration.Default()
	collector.Config.EnablePendingBatchTimeout = false
	collector.CurBatch = buffer.AllocateOutputBatch[*tuple.Tuple2[int64, int64]]()

	record := tuple.NewTuple2(int64(1), int64(10))
	collector.Emit(record)

	record.V2 = 99

	if collector.CurBatch.TotalNumRecords != 1 {
		t.Fatalf("expected 1 buffered record, got %d", collector.CurBatch.TotalNumRecords)
	}

	buffered := collector.CurBatch.Records[0]
	if buffered == record {
		t.Fatal("expected collector to buffer a copy, but original pointer was retained")
	}
	if buffered.V2 != 10 {
		t.Fatalf("expected buffered record to preserve original value 10, got %d", buffered.V2)
	}
}

func TestKeybyCollectorEmitCopiesBufferedRecord(t *testing.T) {
	keyAssigner := ka.NewKeyAssigner(func(rec *tuple.Tuple2[int64, int64]) int64 {
		return rec.V1
	})
	collector := NewKeybyCollector[*tuple.Tuple2[int64, int64], int64](keyAssigner, "keyby")
	collector.Config = configuration.Default()
	collector.Config.EnablePendingBatchTimeout = false
	collector.Config.NumBuckets = 1
	collector.CurBatches = map[uint16]*buffer.Batch[*tuple.Tuple2[int64, int64]]{
		1: buffer.AllocateOutputBatch[*tuple.Tuple2[int64, int64]](),
	}
	collector.Downstreams = map[uint16]*network.Downstream[*tuple.Tuple2[int64, int64]]{
		1: nil,
	}
	collector.RoutingTable = keyby.DeserializeKeyLookupTable([]*pb.BucketRange{{
		WokerId:        1,
		LowerBucketIdx: 0,
		UpperBucketIdx: 0,
	}}, collector.Config)

	record := tuple.NewTuple2(int64(7), int64(21))
	collector.Emit(record)

	record.V2 = 84

	targetBatch := collector.CurBatches[1]
	if targetBatch.TotalNumRecords != 1 {
		t.Fatalf("expected 1 buffered record, got %d", targetBatch.TotalNumRecords)
	}

	buffered := targetBatch.Records[0]
	if buffered == record {
		t.Fatal("expected collector to buffer a copy, but original pointer was retained")
	}
	if buffered.V2 != 21 {
		t.Fatalf("expected buffered record to preserve original value 21, got %d", buffered.V2)
	}
}
