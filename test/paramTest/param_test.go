package paramTest

import (
	"log"
	"testing"
	"time"

	"github.com/CS-551/HoloStream/api/dataflow"
	ka "github.com/CS-551/HoloStream/api/keyAssigner"
	"github.com/CS-551/HoloStream/api/stateClient/stateType"
	"github.com/CS-551/HoloStream/api/tuple"
	"github.com/CS-551/HoloStream/internal/configuration"
	"github.com/CS-551/HoloStream/internal/constants"
	rateLimiter "github.com/CS-551/HoloStream/query/rateLimiter"
	"github.com/CS-551/HoloStream/query/test/models"
	"github.com/CS-551/HoloStream/query/test/sourceFunc"
	"github.com/CS-551/HoloStream/state/stateBackend"
	testutils "github.com/CS-551/HoloStream/test/testUtils"
	"github.com/CS-551/HoloStream/worker"
	"github.com/mus-format/mus-go/varint"
)

const (
	HighReuseOverlapPercent = 80
	LowReuseOverlapPercent  = 10
	MaxRecords              = 500
	UniqueKeysPerBatch      = 10
	RecordsPerBatch         = 100
	Seed                    = 42
)

func TestHighKeyReuse(t *testing.T) {
	log.Println("[E2E] Starting high key reuse test")
	config := configuration.Default()
	numWorkers := 4

	_, workers, _ := testutils.DeployJob(numWorkers, highReuseQuery, config)

	time.Sleep(8 * time.Second)
	log.Println("[E2E] Test completed")

	checkCorrectness(t, workers, MaxRecords, HighReuseOverlapPercent)
	testutils.CleanUpDataFolder()
}

func TestLowKeyReuse(t *testing.T) {
	log.Println("[E2E] Starting low key reuse test")
	config := configuration.Default()
	numWorkers := 4

	_, workers, _ := testutils.DeployJob(numWorkers, lowReuseQuery, config)

	time.Sleep(8 * time.Second)
	log.Println("[E2E] Test completed")

	checkCorrectness(t, workers, MaxRecords, LowReuseOverlapPercent)
	testutils.CleanUpDataFolder()
}

func highReuseQuery() *dataflow.Dataflow {
	return createParamTestDataflow(HighReuseOverlapPercent)
}

func lowReuseQuery() *dataflow.Dataflow {
	return createParamTestDataflow(LowReuseOverlapPercent)
}

func createParamTestDataflow(overlapPercent float64) *dataflow.Dataflow {
	query := dataflow.NewDataflow()

	limiter := rateLimiter.NewRateLimiter([]int{100}, []int{999999})

	sourceCfg := sourceFunc.ParamTestSourceConfig{
		Seed:               Seed,
		MaxRecords:         MaxRecords,
		RecordsPerBatch:    RecordsPerBatch,
		UniqueKeysPerBatch: UniqueKeysPerBatch,
		OverlapPercent:     overlapPercent,
		StartKey:           0,
		StartTimestampMs:   0,
		TimestampStepMs:    10,
		MinValue:           1,
		MaxValue:           10,
		ShuffleWithinBatch: false,
	}

	source := dataflow.NewSource[*models.TestRecord](
		"paramTestSource",
		sourceFunc.ParamTestSourceFunc(limiter, sourceCfg),
	)
	source.SetParallelism(1)
	dataflow.AddOperator(query, source)

	keyAssigner := ka.NewKeyAssigner(func(rec *models.TestRecord) int64 {
		return rec.V1
	})

	mapperFunc := func(rec *models.TestRecord, state *stateType.ValueState[*tuple.Tuple1[int64]]) *models.TestRecord {
		curr, ok := state.Get()
		var total int64
		if ok && curr != nil {
			total = curr.V1
		}
		total += rec.V2
		state.Set(tuple.NewTuple1(total))
		return rec
	}

	mapper := dataflow.NewStatefulMapper[*models.TestRecord, *models.TestRecord, int64, *stateType.ValueState[*tuple.Tuple1[int64]]](
		"accumulator",
		keyAssigner,
		mapperFunc,
	)
	mapper.SetParallelism(2)
	dataflow.AddOperator(query, mapper)

	sink := dataflow.NewSink("sink", func(in *models.TestRecord) {})
	sink.SetParallelism(1)
	dataflow.AddOperator(query, sink)

	dataflow.Add1To1Stream(query, source, mapper)
	dataflow.Add1To1Stream(query, mapper, sink)

	return query
}

func checkCorrectness(t *testing.T, workers []*worker.Worker, maxRecords int, overlapPercent float64) {
	iters := make([]stateBackend.StateIterator, 0)
	for _, w := range workers {
		if w.AssignedTask.IsSink() || w.AssignedTask.IsSource() {
			continue
		}
		iters = append(iters, w.StateService.StateBackendImpl.GetIterator())
	}

	totalKeys := 0
	keySums := make(map[int64]int64)

	for _, iter := range iters {
		for iter.First(); iter.Valid(); iter.Next() {
			keyBytes := iter.Key()
			valueBytes := iter.Value()

			key, _, _ := varint.UnmarshalInt64(keyBytes[constants.KeyPrefixSize:])
			value, _, _ := varint.UnmarshalInt64(valueBytes)

			totalKeys++
			keySums[key] += value
		}
	}

	if totalKeys == 0 {
		t.Fatal("No keys found in state after processing")
	}

	log.Printf("[E2E] Total keys: %d, Total records: %d\n", totalKeys, maxRecords)
	for k, v := range keySums {
		log.Printf("[E2E] Key: %d, Accumulated Sum: %d\n", k, v)
	}
}
