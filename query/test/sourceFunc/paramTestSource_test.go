package sourceFunc

import (
	"testing"

	"github.com/CS-551/HoloStream/api/timestampAssigner"
	"github.com/CS-551/HoloStream/api/tuple"
	"github.com/CS-551/HoloStream/internal/buffer"
	pb "github.com/CS-551/HoloStream/internal/grpc"
	"github.com/CS-551/HoloStream/internal/supplier"
	"github.com/CS-551/HoloStream/internal/utils"
	"github.com/CS-551/HoloStream/internal/watermark"
	rateLimiter "github.com/CS-551/HoloStream/query/rateLimiter"
	models "github.com/CS-551/HoloStream/query/test/models"
)

type collectingTestCollector struct {
	records []*models.TestRecord
}

func (c *collectingTestCollector) Emit(record tuple.Tuple) {
	rec, ok := record.(*models.TestRecord)
	if !ok {
		return
	}
	c.records = append(c.records, rec)
}

func (c *collectingTestCollector) Setup(*utils.OperatorSetupParas) {}

func (c *collectingTestCollector) PauseEmit() {}

func (c *collectingTestCollector) ResumeEmit() {}

func (c *collectingTestCollector) UpdateRouting(
	[]*pb.DownstreamInfo,
	[]*pb.DownstreamInfo,
	*pb.SerializedKeyLookupTable,
) {
}

func (c *collectingTestCollector) Terminate() {}

func (c *collectingTestCollector) BroadcastWatermark(*buffer.Watermark, bool) {}

func (c *collectingTestCollector) SetTsAssignerAndWatermarkGenerator(
	timestampAssigner.TimestampAssignerAPI,
	*watermark.PeriodicWatermarkGenerator,
) {
}

func (c *collectingTestCollector) GetWatermarkGenerator() *watermark.PeriodicWatermarkGenerator {
	return nil
}

func (c *collectingTestCollector) GetTsAssigner() (timestampAssigner.TimestampAssignerAPI, bool) {
	return nil, false
}

func (c *collectingTestCollector) SetCurrentTimestamp(int64) {}

func (c *collectingTestCollector) ConstructSubSupplier() supplier.SubSupplier {
	return nil
}

func TestParamTestSourceFuncBatchOverlapExample(t *testing.T) {
	limiter := rateLimiter.NewRateLimiter([]int{1000}, []int{999999})
	cfg := ParamTestSourceConfig{
		Seed:               42,
		MaxRecords:         12,
		RecordsPerBatch:    4,
		UniqueKeysPerBatch: 4,
		OverlapPercent:     50.0,
		StartKey:           0,
		StartTimestampMs:   1700000000000,
		TimestampStepMs:    1,
		MinValue:           30,
		MaxValue:           39,
		ShuffleWithinBatch: false,
	}

	collector := &collectingTestCollector{}
	ParamTestSourceFunc(limiter, cfg)(collector)

	if len(collector.records) != cfg.MaxRecords {
		t.Fatalf("expected %d records, got %d", cfg.MaxRecords, len(collector.records))
	}

	batch1 := uniqueKeys(collector.records[0:4])
	batch2 := uniqueKeys(collector.records[4:8])
	batch3 := uniqueKeys(collector.records[8:12])

	if overlap := overlapCount(batch1, batch2); overlap != 2 {
		t.Fatalf("expected batch1/batch2 overlap of 2 keys, got %d", overlap)
	}
	if overlap := overlapCount(batch2, batch3); overlap != 2 {
		t.Fatalf("expected batch2/batch3 overlap of 2 keys, got %d", overlap)
	}

	if collector.records[0].V3 != cfg.StartTimestampMs {
		t.Fatalf("expected first timestamp %d, got %d", cfg.StartTimestampMs, collector.records[0].V3)
	}
	if collector.records[len(collector.records)-1].V3 != cfg.StartTimestampMs+int64(cfg.MaxRecords-1)*cfg.TimestampStepMs {
		t.Fatalf("unexpected last timestamp %d", collector.records[len(collector.records)-1].V3)
	}
}

func uniqueKeys(records []*models.TestRecord) map[int64]struct{} {
	keys := make(map[int64]struct{}, len(records))
	for _, record := range records {
		keys[record.V1] = struct{}{}
	}
	return keys
}

func overlapCount(a, b map[int64]struct{}) int {
	overlap := 0
	for key := range a {
		if _, ok := b[key]; ok {
			overlap++
		}
	}
	return overlap
}
