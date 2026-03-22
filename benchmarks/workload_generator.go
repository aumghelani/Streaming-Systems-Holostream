// workload_generator.go generates synthetic batches of records with configurable key distributions.
package benchmarks

import (
	"fmt"
	"math/rand"
	"os"
	"strconv"

	"github.com/CS-551/HoloStream/api/tuple"
)

// KeyDistribution selects the key access pattern for generated workloads.
type KeyDistribution string

const (
	UniformDist KeyDistribution = "uniform"
	HotColdDist KeyDistribution = "hotcold" // explicit hot/cold split
)

// WorkloadConfig controls workload generation parameters.
type WorkloadConfig struct {
	TotalKeys      int
	HotKeyFraction float64 // e.g. 0.1 = 10% of keys are hot
	HotKeyRatio    float64 // e.g. 0.9 = 90% of records hit hot keys
	BatchSize      int
	NumBatches     int
	Distribution   KeyDistribution
	ComputeMode    string // "low" or "high"
}

// DefaultWorkloadConfig returns a reasonable starting configuration.
// BatchSize can be overridden at runtime via the BENCH_BATCH_SIZE environment variable.
func DefaultWorkloadConfig() WorkloadConfig {
	batchSize := 1000
	if envVal := os.Getenv("BENCH_BATCH_SIZE"); envVal != "" {
		if parsed, err := strconv.Atoi(envVal); err == nil && parsed > 0 {
			batchSize = parsed
		}
	}

	return WorkloadConfig{
		TotalKeys:      10000,
		HotKeyFraction: 0.1,
		HotKeyRatio:    0.9,
		BatchSize:      batchSize,
		NumBatches:     100,
		Distribution:   HotColdDist,
		ComputeMode:    "low",
	}
}

// GenerateBatch produces a slice of records matching the Counter example's
// source type (*tuple.Tuple2[string, float64]).
func GenerateBatch(config WorkloadConfig, rng *rand.Rand) []*tuple.Tuple2[string, float64] {
	batch := make([]*tuple.Tuple2[string, float64], config.BatchSize)

	// Pre-compute hot/cold key boundary
	hotKeyCount := int(float64(config.TotalKeys) * config.HotKeyFraction)
	if hotKeyCount < 1 {
		hotKeyCount = 1
	}

	for i := 0; i < config.BatchSize; i++ {
		var keyIndex int

		switch config.Distribution {
		case HotColdDist:
			// Each record independently picks hot vs cold based on HotKeyRatio
			if rng.Float64() < config.HotKeyRatio {
				keyIndex = rng.Intn(hotKeyCount)
			} else {
				keyIndex = hotKeyCount + rng.Intn(config.TotalKeys-hotKeyCount)
			}
		default: // UniformDist
			keyIndex = rng.Intn(config.TotalKeys)
		}

		batch[i] = &tuple.Tuple2[string, float64]{
			V1: fmt.Sprintf("key-%d", keyIndex),
			V2: 1.0,
		}
	}

	return batch
}

// GenerateAllBatches produces NumBatches batches from the given config.
func GenerateAllBatches(config WorkloadConfig) [][]*tuple.Tuple2[string, float64] {
	rng := rand.New(rand.NewSource(42))
	batches := make([][]*tuple.Tuple2[string, float64], config.NumBatches)
	for i := 0; i < config.NumBatches; i++ {
		batches[i] = GenerateBatch(config, rng)
	}
	return batches
}

// ExtractKeys returns all V1 (key) fields from a batch of records.
func ExtractKeys(batch []*tuple.Tuple2[string, float64]) []string {
	keys := make([]string, len(batch))
	for i, record := range batch {
		keys[i] = record.V1
	}
	return keys
}
