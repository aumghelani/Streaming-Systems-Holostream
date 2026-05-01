# CS551 - Group 5: Optimizing Cache Management Strategies in HoloStream

**Team Members:**
Audrey Ballarin · Sanyam Sunil Jain · Akash Sivanandan · Brian Choi · Aum Ghelani

---

## Table of Contents

1. [Project Overview](#project-overview)
2. [Cache Modes](#cache-modes)
3. [Configuration](#configuration)
4. [Building the Project](#building-the-project)
5. [Deploying a Dataflow](#deploying-a-dataflow)
6. [Running Tests](#running-tests)
7. [Reproducing Experimental Results](#reproducing-experimental-results)
8. [Cluster Deployment](#cluster-deployment)
9. [Key Results Summary](#key-results-summary)
10. [Additional Results](#additional-results)

---

## Project Overview

HoloStream's standard batch processing cycle fetches state for an entire batch into a cache, processes the batch against that cache, then flushes any modifications back to the backend before moving on. This minimizes round trips, but forces processing to block while state is fetched at the start of every batch and does unnecessary work for operators that never read the state they were going to load.

For our project, we implemented two cache management optimizations, each targeting one of those inefficiencies.

**Cache Disabling**: bypassing the cache layer entirely. With `StateCacheMode: disabled`, every record fetches and flushes directly to the backend with no intermediate cache.

We also added a more targeted variant for append-only workloads: a `WriteOnly` flag on `StatefulMapper` that skips just the fetch step. Without it, operators using `ListState` with append-only semantics still pay the cost of a bulk fetch every batch for state they never end up using.

**Cross-Batch Caching**: a persistent cache mode that keeps state in memory across batch boundaries instead of resetting after every batch. The cache is only updated for misses and only flushed for dirty entries.

An optional exact-match prefetch for the next batch runs in the background while the current batch is still processing, which hides fetch latency behind computation. The full design, sequence diagrams, and data safety model are documented in [`CROSS_BATCH_CACHING_ARCHITECTURE.md`](./CROSS_BATCH_CACHING_ARCHITECTURE.md).

Our tests evaluate both optimizations under different workload configurations using a synthetic dataflow pipeline:

```
source -> statefulMap -> sink
```

The source emits records at a configurable rate. For our cache-disabling experiments we kept this fixed at 1000 records/sec. For the cross-batch experiments we swept across 1000, 5000, and 10000 records/sec to find where each strategy starts to saturate.

The `statefulMap` performs state access with configurable key reuse and operator mode. Metrics are collected per batch, broken down into fetch, process, flush, and total time, and saved to a SQLite database for analysis.

---

## Cache Modes

The system supports three cache modes, controlled by `StateCacheMode` in `config.yaml`:

| Mode | Behavior |
|------|----------|
| `disabled` | No in-memory cache. Every record fetches and flushes directly to the configured backend. |
| `batch` | Cache is populated per batch and replaced on the next fetch. Original HoloStream behavior. |
| `cross-batch` | Cache persists across batch boundaries. Only misses are fetched, only dirty entries are flushed. Supports exact-match prefetch and capacity-based eviction. |

The `WriteOnly` flag on `StatefulMapper` only takes effect under `disabled` mode. It lives inside the cache-disabled branch of `ProcessBatch` and skips the per-record `FetchDirectSimpleState` call when the operator never reads existing state. Under `batch` or `cross-batch`, the flag has no effect because the bulk fetch happens before the operator runs.

---

## Configuration

All runtime behavior is controlled by `config.yaml`. The relevant fields for cache management:

```yaml
# Cache mode: disabled | batch | cross-batch
StateCacheMode: cross-batch

# Enable background prefetch of the next batch (forced true in cross-batch mode)
PrefetchBatch: true

# Maximum number of entries retained in the cross-batch cache per state
CrossBatchCacheCapacity: 1000

# Eviction policy when capacity is exceeded: lru | random
CrossBatchEvictionPolicy: lru
```

Setting `StateCacheMode: cross-batch` automatically enables `PrefetchBatch`.

For the performance tests, you do not need to edit `config.yaml` between runs. Each test calls a shared `runExperiment` helper that loads `config.yaml` and then overrides `StateCacheMode`, `CrossBatchCacheCapacity`, and `CrossBatchEvictionPolicy` in code based on the test's parameters. The `WriteOnly` flag is set on the mapper operator inside `CreateTestDataflow` based on the operator mode (`appendwriteonly` and `writeonly` set it true).

---

## Building the Project

```bash
# From the root of the repository
make
```

This produces binaries under `./bin/`.

---

## Deploying a Dataflow

### 1. Define the dataflow

Edit `user/user.go`. Example queries are in `query/examples/`.

### 2. Compile

```bash
make
```

### 3. Start the coordinator

```bash
./bin/coordinator config.yaml
```

### 4. Start workers

Each worker holds one task, so the total number of workers should be at least the total parallelism of your dataflow:

```bash
./bin/worker [data-plane-port] [state-comm-port]
```

Workers register themselves to the coordinator automatically.

### 5. Deploy

```bash
./bin/client deploy config.yaml
```

---

## Running Tests

### Unit and correctness tests (StateClient)

These cover cross-batch cache semantics, prefetch isolation, active flush context binding, multi-state miss rules, deleted-entry eviction, and setup behavior:

```bash
go test -v ./api/stateClient/...
```

Key test files:
- `api/stateClient/stateClient_crossbatch_test.go`: cross-batch retention, deduplication, many-batch reuse
- `api/stateClient/prefetch_correctness_test.go`: prefetch does not corrupt active cache or flush context
- `api/stateClient/stateClient_correctness_test.go`: stale prefetch rejection, exact-match semantics
- `api/stateClient/stateClient_setup_test.go`: mode-specific setup behavior

### End-to-end correctness tests

These deploy the full pipeline and verify that all records are processed correctly across all three cache modes, including low-reuse, append-only, write-only, and small-cache scenarios:

```bash
go test -v ./query/test -run TestCorrectness
```

Notable tests:
- `TestCorrectnessNoneOverlap`
- `TestCorrectnessPartialOverlap`
- `TestSmallCache`

### Cache-disabling performance tests

Each test runs one specific combination of reuse level, operator mode, and cache strategy for 30 seconds. Tests are run individually to avoid port conflicts between sequential runs:

```bash
# Run a single test
go test -v ./query/test -run TestHighReuseReadWriteEnabled

# Run all cache-disabling experiments sequentially
./runExperiments.sh
```

If needed, grant execute permission first:

```bash
chmod +x runExperiments.sh
```

Available tests:

| Test Name | Reuse | Mode | State Type | Cache |
|-----------|-------|------|------------|-------|
| TestHighReuseReadWriteEnabled | high | readwrite | ValueState | enabled |
| TestHighReuseReadWriteDisabled | high | readwrite | ValueState | disabled |
| TestLowReuseReadWriteEnabled | low | readwrite | ValueState | enabled |
| TestLowReuseReadWriteDisabled | low | readwrite | ValueState | disabled |
| TestHighReuseAppendOnlyEnabled | high | appendonly | ListState | enabled |
| TestHighReuseAppendOnlyDisabled | high | appendonly | ListState | disabled |
| TestHighReuseAppendWriteOnlyEnabled | high | appendwriteonly | ListState | enabled |
| TestHighReuseAppendWriteOnlyDisabled | high | appendwriteonly | ListState | disabled |

### Cross-batch performance tests

These compare all three cache modes across high/low reuse, readwrite/appendonly, batch overlap settings, high-rate input, and varying cache capacity and eviction policies:

```bash
go test -v ./query/test -run TestPerformance
```

Test file: `query/test/performance_suite_test.go`

---

## Reproducing Experimental Results

### Step 1: Run the experiments

```bash
./runExperiments.sh
```

Each test saves its metrics database to:

```
query/savedresults/high_reuse_readwrite_enabled/metricCollector.db
query/savedresults/high_reuse_readwrite_disabled/metricCollector.db
query/savedresults/low_reuse_readwrite_enabled/metricCollector.db
query/savedresults/low_reuse_readwrite_disabled/metricCollector.db
query/savedresults/high_reuse_appendonly_enabled/metricCollector.db
query/savedresults/high_reuse_appendonly_disabled/metricCollector.db
query/savedresults/high_reuse_appendwriteonly_enabled/metricCollector.db
query/savedresults/high_reuse_appendwriteonly_disabled/metricCollector.db
```

### Step 2: Print metrics for a configuration

Use `get_metrics.py` to query the metrics database. Update the following variables in the script to point to the desired database and operator names:

```python
metric_db_path = "./query/savedresults/high_reuse_readwrite_enabled/metricCollector.db"
source_operator = "testSourceOperator"
stateful_operator = "testStatefulMapper"
sink_operator = "testSink"
```

Then run:

```bash
python3 get_metrics.py

# To save output to a file
python3 get_metrics.py > high_reuse_readwrite_enabled_results.txt
```

This prints source output rate, sink input rate, per-batch segment breakdown (fetch, process, flush), and total batch time for the specified operator.

### Test parameters reference

**Key reuse (`reuseLevel`)**
- `high`: 20 unique keys. Many records share the same key, so deduplication in the cache path reduces 1000 records to 20 bulk operations.
- `low`: 1000 unique keys (one per record). Deduplication provides no benefit since nearly every key is unique.

**Operator mode (`mode`)**
- `readwrite`: Uses `ValueState`. The operator reads existing state (`Get`), modifies it, and writes it back (`Set`).
- `appendonly`: Uses `ListState` with `Add` (append only). The operator never reads existing state but still fetches it (`WriteOnly = false`). Flush uses incremental serialization (`MergeOne`) to write only the new element.
- `appendwriteonly`: Uses `ListState` with `Add` and `WriteOnly = true`. Skips the state fetch entirely. Flush still uses incremental serialization. This is the configuration where we found cache disabling outperforming normal caching.

**Source rate:** 1000 records/sec for cache-disabling tests. The cross-batch performance tests sweep 1000, 5000, and 10000 records/sec to find the saturation point for each cache mode. Each test runs for 30 seconds.

---

## Cluster Deployment

We include two scripts to deploy the project on a CloudLab cluster. A 4-node cluster is assumed: node 0 is the coordinator and where the scripts are run from; nodes 1-3 are workers.

More detailed deployment notes (including troubleshooting and per-node setup) can be found in [`CLUSTER_DEPLOYMENT.md`](./CLUSTER_DEPLOYMENT.md).

### Prerequisites

**Go**

```bash
cd ~
wget https://go.dev/dl/go1.25.6.linux-amd64.tar.gz
sudo tar -C /usr/local -xzf go1.25.6.linux-amd64.tar.gz
rm -rf go1.25.6.linux-amd64.tar.gz
export PATH=$PATH:/usr/local/go/bin
source ~/.profile
go version
```

**Script permissions**

```bash
chmod +x cluster_distribute.sh cluster_cleanup.sh
```

**SSH**

You need SSH keys set up so the scripts can run commands on other nodes. Verify with:

```bash
ssh -n <node_name> "hostname"
```

To avoid repeatedly entering a passphrase, use an SSH agent:

```bash
eval `ssh-agent -s`
ssh-add ~/.ssh/id_ed25519   # or id_rsa depending on your key
```

### Deploying

The distribute script must be run from node 0, takes the username of the user running the script (for path resolution) and the number of workers to start, and distributes workers to nodes in round-robin order:

```bash
./cluster_distribute.sh <user_name> <num_workers>
```

Then start the client:

```bash
./bin/client deploy config.yaml
```

Each worker's log is stored on its respective node.

### Stopping

```bash
./cluster_cleanup.sh <user_name>
```

This stops the coordinator and all workers.

### Changing the query

Edit `user/user.go` to specify a different dataflow before running `make` and distributing.

---

## Key Results Summary

### Cache Disabling

| Configuration | Result |
|---------------|--------|
| High key reuse, read-write | Cache enabled ~7x faster due to deduplication reducing 1000 records to 20 bulk operations |
| Low key reuse, read-write | Both strategies converge; cache enabled marginally faster |
| High key reuse, append-only + WriteOnly=true | Cache disabled wins by skipping bulk fetches of state the operator never reads; advantage grows over time as ListState accumulates |

### Cross-Batch Caching

The full set of cross-batch results is in the `results/` subdirectory of the repo. This includes the runs we showed in our final demonstration, additional experiment results for batch key overlap, and comparison CSV files across the three cache modes.

For rendered figures (aggregated throughput comparison, latency breakdown, and throughput-vs-rate plots) see our analysis notebook:

[Cross-batch results notebook (Colab)](https://colab.research.google.com/drive/1dENZrIXiiYOi8oV89Oajeix99y8EE9wA?usp=sharing)
