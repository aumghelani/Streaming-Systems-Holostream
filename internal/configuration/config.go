package configuration

import (
	"encoding/json"
	"time"
)

// Each component of the system (e.g. Worker) has a different snapshot of the
// configuration
type Configuration struct {
	/**************************************************************************
								   General configs
	**************************************************************************/

	// Coordinator control plane address: IP:port
	CoordinatorAddr string `yaml:"CoordinatorAddr"`

	// Coordinator API service address: IP:port
	CoordinatorAPIAddr string `yaml:"CoordinatorAPIAddr"`

	// Coordinator metric collector service address: IP:port
	CoordinatorMetricCollectorAddr string `yaml:"CoordinatorMetricCollectorAddr"`

	// Data plane listening port
	DataPlanePort string `yaml:"DataPlanePort"`

	// State comm service listening port
	StateCommPort string `yaml:"StateCommPort"`

	// Buffer size: # of batch slots in input/output buffer
	BufferSize int64 `yaml:"BufferSize"`

	// Lock-free buffer sleep interval: waiting time when ring buffer detects
	// buffer full/empty
	BufferSleepInterval time.Duration `yaml:"BufferSleepInterval"`

	// Batch size: # of max bytes a batch can hold (after serialization)
	BatchSize int64 `yaml:"BatchSize"`

	// For pre-allocated batch in batch pool, default initial # of allocated
	// record slots
	PreAllocatedBatchInitCapacity int64 `yaml:"PreAllocatedBatchInitCapacity"`

	// Enable pending batch timeout flush
	EnablePendingBatchTimeout bool `yaml:"EnablePendingBatchTimeout"`

	// Collector pending batch timeout flush interval. This is only used when
	// EnablePendingBatchTimeout is true
	PendingBatchTimeoutInterval time.Duration `yaml:"PendingBatchTimeoutInterval"`

	// Task placement policy: "random", "custom"
	TaskPlacementPolicy string `yaml:"TaskPlacementPolicy"`

	// [custom task placement] path to custom task placement file
	CustomTaskPlacementFile string `yaml:"CustomTaskPlacementFile"`

	/**************************************************************************
								   State configs
	**************************************************************************/

	// Type of the state backend in state service: "memory", "pebble", "tikv"
	StateBackendType string `yaml:"StateBackendType"`

	// If "pebble" is used - config if to disable Write-Ahead Logging (WAL). WAL
	// is a mechanism to ensure durability and crash recovery by recording
	// writes to a log before applying them to the database
	PebbleDisableWAL bool `yaml:"PebbleDisableWAL"`

	// If "pebble" is used - config MemTableSize in bytes
	PebbleMemTableSize uint64 `yaml:"PebbleMemTableSize"`

	// If "pebble" is used - config if to immediately flush disk on each write
	PebbleSyncOnWrite bool `yaml:"PebbleSyncOnWrite"`

	// If "tikv" is used - config DB address
	TiKVAddr string `yaml:"TiKVAddr"`

	// [State Comm Service] State migration gRPC message chunk size in bytes
	// State is truncated into chunks of this size for migration
	StateMigrationChunkSize uint64 `yaml:"StateMigrationChunkSize"`

	// Disable the batch-oriented state cache in StateClient. When true,
	// stateful operators fetch and flush state per record instead of using the
	// per-batch cache.
	// DisableStateCache bool `yaml:"DisableStateCache"`

	/**************************************************************************
					  Cross batch caching related flags
	**************************************************************************/

	StateCacheMode string `yaml:"StateCacheMode"`
	PrefetchBatch  bool   `yaml:"PrefetchBatch"`
	// Below two flags are ignored unless statecache mode is cross batch
	CrossBatchEvictionPolicy string `yaml:"CrossBatchEvictionPolicy"`
	CrossBatchCacheCapacity  int    `yaml:"CrossBatchCacheCapacity"`

	// Size of the state cache per stateID in number of k-v pairs
	CacheSize int64 `yaml:"CacheSize"`

	// Policy by which cache will be evicted: "random", "lru"
	// random or least recently used
	CachePolicy string `yaml:"CachePolicy"`

	/**************************************************************************
					  Key space partitioning related configs
	**************************************************************************/

	// Number of buckets for fixed key space partitioning
	NumBuckets int64 `yaml:"NumBuckets"`

	// Which hash function to use
	// Now only support "murmurhash"
	HashFuncType string `yaml:"HashFuncType"`

	// Key hash function seed
	KeyHashSeed uint64 `yaml:"KeyHashSeed"`

	// Partition policy: "consistent-hashing", "uniform"
	PartitionPolicy string `yaml:"PartitionPolicy"`

	// [Consistent hashing policy] number of tokens generated for each worker
	HashPartitionNumTokens int `yaml:"HashPartitionNumTokens"`

	// [Consistent hashing policy] list of seeds for hash functions
	HashPartitionSeeds []uint64 `yaml:"HashPartitionSeeds"`

	/**************************************************************************
								Metrics related config
	**************************************************************************/

	MetricsInterval time.Duration `yaml:"MetricsInterval"`

	MetricsDBPath string `yaml:"MetricsDBPath"`

	/**************************************************************************
						    Configs for reconfiguration
	**************************************************************************/

	// Protocol used during reconfiguration: "stop-and-restart"
	ReconfigProtocol string `yaml:"ReconfigProtocol"`

	/**************************************************************************
								   Debug configs
	**************************************************************************/

	// Debug mode: print debug messages
	DebugMode bool `yaml:"DebugMode"`

	// Watermark debug mode: print watermark debug messages
	WatermarkDebug bool `yaml:"WatermarkDebug"`
}

// Default configuration values
func Default() *Configuration {
	return &Configuration{
		// Basic config
		CoordinatorAddr:                "localhost:8888",
		CoordinatorAPIAddr:             "localhost:9999",
		CoordinatorMetricCollectorAddr: "localhost:8889",
		DataPlanePort:                  "8900",
		StateCommPort:                  "8901",
		BufferSize:                     20,
		BufferSleepInterval:            time.Millisecond,
		BatchSize:                      32768,
		PreAllocatedBatchInitCapacity:  2000,
		EnablePendingBatchTimeout:      true,
		PendingBatchTimeoutInterval:    200 * time.Millisecond,
		TaskPlacementPolicy:            "random",
		CustomTaskPlacementFile:        "./scripts/taskPlacement/customPlacement.txt",
		// State service config
		StateBackendType:        "pebble",
		PebbleDisableWAL:        true,
		PebbleMemTableSize:      67108864,
		PebbleSyncOnWrite:       false,
		TiKVAddr:                "192.168.1.101:2379",
		StateMigrationChunkSize: 1048576,
<<<<<<< HEAD
		DisableStateCache:       true,
		CacheSize:               256,
		CachePolicy:             "random",
=======
		StateCacheMode:          "batch",
		PrefetchBatch:           false,
>>>>>>> origin/feat/cross-batch
		// Configs for key partitioning
		NumBuckets:             1024,
		HashFuncType:           "murmurhash",
		KeyHashSeed:            1234,
		PartitionPolicy:        "consistent-hashing",
		HashPartitionNumTokens: 5,
		HashPartitionSeeds:     []uint64{2345, 5678, 91011, 121314, 151617},
		// Metric
		MetricsInterval: 5 * time.Second,
		MetricsDBPath:   "data/metricDB/metricCollector.db",
		// Reconfig
		ReconfigProtocol: "stop-and-restart",
		// Debug
		DebugMode:      false,
		WatermarkDebug: false,
	}
}

// Deep copy the config to generate a new config with same values
func DeepCopyConfig(cfg *Configuration) *Configuration {
	data, _ := json.Marshal(cfg)
	copy := &Configuration{}
	json.Unmarshal(data, copy)
	return copy
}
