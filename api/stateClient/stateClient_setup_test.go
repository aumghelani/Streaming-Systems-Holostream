package stateClient

import (
	"testing"

	"github.com/CS-551/HoloStream/api/stateClient/stateType"
	"github.com/CS-551/HoloStream/api/tuple"
	"github.com/CS-551/HoloStream/internal/configuration"
	"github.com/CS-551/HoloStream/state"
)

func TestSetupEnablesPrefetchForCrossBatchMode(t *testing.T) {
	config := configuration.Default()
	config.StateBackendType = "memory"
	config.StateCacheMode = string(StateCacheModeCrossBatch)
	config.PrefetchBatch = false
	config.CrossBatchCacheCapacity = 100 // added capacity and policy from config
    config.CrossBatchEvictionPolicy = "lru"

	sc := NewStateClient[int64](SimpleStateClient)
	RegisterState[*stateType.ValueState[*tuple.Tuple1[int64]]](sc)
	sc.Setup(1, state.NewStateService(config), config)

	if !config.PrefetchBatch {
		t.Fatalf("expected cross-batch mode to force PrefetchBatch=true")
	}
	if sc.StateCacheMode() != StateCacheModeCrossBatch {
		t.Fatalf("expected state cache mode %q, got %q", StateCacheModeCrossBatch, sc.StateCacheMode())
	}
}

func TestSetupLeavesPrefetchUnchangedOutsideCrossBatchMode(t *testing.T) {
	for _, mode := range []StateCacheMode{StateCacheModeBatch, StateCacheModeDisabled} {
		config := configuration.Default()
		config.StateBackendType = "memory"
		config.StateCacheMode = string(mode)
		config.PrefetchBatch = false

		sc := NewStateClient[int64](SimpleStateClient)
		RegisterState[*stateType.ValueState[*tuple.Tuple1[int64]]](sc)
		sc.Setup(1, state.NewStateService(config), config)

		if config.PrefetchBatch {
			t.Fatalf("expected mode %q to leave PrefetchBatch disabled", mode)
		}
	}
}
