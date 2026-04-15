package sourceFunc

import (
	"math"
	"math/rand"
	"time"

	"github.com/CS-551/HoloStream/api/collector"
	rateLimiter "github.com/CS-551/HoloStream/query/rateLimiter"
	models "github.com/CS-551/HoloStream/query/test/models"
)

type ParamTestSourceConfig struct {
	Seed               int64
	MaxRecords         int
	RecordsPerBatch    int
	UniqueKeysPerBatch int
	// OverlapPercent controls how many unique keys are reused from batch N in batch N+1.
	OverlapPercent     float64
	StartKey           int64
	StartTimestampMs   int64
	TimestampStepMs    int64
	MinValue           int64
	MaxValue           int64
	ShuffleWithinBatch bool
}

// ParamTestSourceFunc generates deterministic test data with explicit batch-to-batch key overlap.
func ParamTestSourceFunc(
	rateLimiter *rateLimiter.RateLimiter,
	cfg ParamTestSourceConfig,
) func(collector.Collector) {
	validateParamTestSourceConfig(rateLimiter, cfg)

	overlapKeys := overlapKeyCount(cfg.UniqueKeysPerBatch, cfg.OverlapPercent)

	return func(co collector.Collector) {
		rng := rand.New(rand.NewSource(cfg.Seed))
		nextKey := cfg.StartKey
		recordsEmitted := 0
		recordsInBatch := 0
		var batchKeys []int64
		var prevBatchKeys []int64

		for recordsEmitted < cfg.MaxRecords {
			startTime := time.Now()
			eventRate := rateLimiter.GetRateLimit()
			currentEvent := 0

			for currentEvent < eventRate && recordsEmitted < cfg.MaxRecords {
				if recordsInBatch == 0 {
					// Build the next batch's unique keyset by reusing a slice of the
					// previous batch and filling the remainder with fresh keys.
					batchKeys, nextKey = buildBatchKeys(prevBatchKeys, nextKey, cfg.UniqueKeysPerBatch, overlapKeys, cfg.ShuffleWithinBatch, rng)
					prevBatchKeys = append([]int64(nil), batchKeys...)
				}

				// Cycle through the batch keyset so RecordsPerBatch can exceed the
				// number of unique keys while keeping the batch composition stable.
				key := batchKeys[recordsInBatch%len(batchKeys)]
				value := cfg.MinValue
				if cfg.MaxValue > cfg.MinValue {
					value += int64(rng.Intn(int(cfg.MaxValue-cfg.MinValue) + 1))
				}

				record := &models.TestRecord{
					V1: key,
					V2: value,
					V3: cfg.StartTimestampMs + int64(recordsEmitted)*cfg.TimestampStepMs,
				}
				co.Emit(record)

				recordsEmitted++
				recordsInBatch++
				currentEvent++

				if recordsInBatch == cfg.RecordsPerBatch {
					recordsInBatch = 0
				}
			}

			timeElapsed := time.Since(startTime)
			if timeElapsed < time.Second {
				time.Sleep(time.Second - timeElapsed)
			}
			rateLimiter.Interval++
		}
	}
}

func validateParamTestSourceConfig(rateLimiter *rateLimiter.RateLimiter, cfg ParamTestSourceConfig) {
	if rateLimiter == nil {
		panic("ParamTestSourceFunc: rateLimiter must not be nil")
	}
	if cfg.MaxRecords < 0 {
		panic("ParamTestSourceFunc: MaxRecords must be >= 0")
	}
	if cfg.RecordsPerBatch <= 0 {
		panic("ParamTestSourceFunc: RecordsPerBatch must be > 0")
	}
	if cfg.UniqueKeysPerBatch <= 0 {
		panic("ParamTestSourceFunc: UniqueKeysPerBatch must be > 0")
	}
	if cfg.OverlapPercent < 0 || cfg.OverlapPercent > 100 {
		panic("ParamTestSourceFunc: OverlapPercent must be between 0 and 100")
	}
	if cfg.TimestampStepMs < 0 {
		panic("ParamTestSourceFunc: TimestampStepMs must be >= 0")
	}
	if cfg.MinValue > cfg.MaxValue {
		panic("ParamTestSourceFunc: MinValue must be <= MaxValue")
	}
}

// overlapKeyCount converts a percentage into the exact reused-key count per batch.
func overlapKeyCount(uniqueKeysPerBatch int, overlapPercent float64) int {
	overlapKeys := int(math.Round(float64(uniqueKeysPerBatch) * overlapPercent / 100.0))
	if overlapKeys < 0 {
		return 0
	}
	if overlapKeys > uniqueKeysPerBatch {
		return uniqueKeysPerBatch
	}
	return overlapKeys
}

// buildBatchKeys creates the unique keyset for one batch.
// It first reuses keys from the previous batch, then appends new keys.
func buildBatchKeys(
	prevBatchKeys []int64,
	nextKey int64,
	uniqueKeysPerBatch int,
	overlapKeys int,
	shuffleWithinBatch bool,
	rng *rand.Rand,
) ([]int64, int64) {
	batchKeys := make([]int64, 0, uniqueKeysPerBatch)

	if len(prevBatchKeys) > 0 && overlapKeys > 0 {
		prevKeys := append([]int64(nil), prevBatchKeys...)
		rng.Shuffle(len(prevKeys), func(i, j int) {
			prevKeys[i], prevKeys[j] = prevKeys[j], prevKeys[i]
		})
		batchKeys = append(batchKeys, prevKeys[:minInt(overlapKeys, len(prevKeys))]...)
	}

	for len(batchKeys) < uniqueKeysPerBatch {
		batchKeys = append(batchKeys, nextKey)
		nextKey++
	}

	if shuffleWithinBatch {
		rng.Shuffle(len(batchKeys), func(i, j int) {
			batchKeys[i], batchKeys[j] = batchKeys[j], batchKeys[i]
		})
	}

	return batchKeys, nextKey
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}
