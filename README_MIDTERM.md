# CS551 - Group 5: Optimizing Cache Management Strategies in HoloStream
## Midterm Results - Cache Disabling Implementation and Experiments
**Team Members:**\
Audrey Ballarin · Sanyam Sunil Jain · Akash Sivanandan · Brian Choi · Aum Ghelani

## Overview

Our tests evaluate cache disabling performance under different workload
configurations using a synthetic dataflow pipeline:

```
source -> statefulMap -> sink
```

The source emits records at a configurable rate (Our tests use 1000 records/sec. For future experiments, we should vary this rate to test whether cache disabling causes backpressure or bottlenecking at higher throughput where the pipeline can no longer keep up). The statefulMap performs state access (read/write or append only) with configurable key reuse (20 vs 1000 for our tests). Metrics are collected per batch (segments: fetch, process, flush, and total average per batch time) and saved to a SQLite database for analysis.

## Test Parameters

### Key Reuse (`reuseLevel`)

- **high**: 20 unique keys. Many records share the same key, so deduplication   in the cache path reduces 1000 records to 20 bulk operations.
- **low**: 1000 unique keys (one per record). Deduplication provides no benefit since nearly every key is unique.

### Operator Mode (`mode`)

- **readwrite**: Uses ValueState. The operator reads existing state (`Get`),
  modifies it, and writes it back (`Set`). 
- **appendonly**: Uses ListState with `Add` (append only). The operator never reads existing state but still fetches it (WriteOnly flag is set to false). The flush uses incremental serialization (MergeOne) to write only the new element.
- **appendwriteonly**: Uses ListState with `Add` (append only) and WriteOnly flag set to true. Skips the state fetch entirely, and the flush still uses incremental serialization. This is the configuration where we found cache disabling outperforming normal caching.

### Cache Strategy

Controlled by `config.DisableStateCache`:
- **Cache enabled** (false): Bulk fetch, in-memory cache, bulk flush per batch.
- **Cache disabled** (true): Per record fetch and flush directly to PebbleDB, bypassing the cache entirely.

## Running the Tests

Each test function runs one specific combination of reuse level, mode, and cache strategy. Tests are run individually to avoid port conflicts between sequential runs.

### Available Tests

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

### Running a Single Test

```bash
go test -v ./query/test -run TestHighReuseReadWriteEnabled
```

Each test runs the pipeline for 30 seconds, saves the metrics database to a folder under `query/savedresults`, and cleans up the working data directory.

### Running All Tests

Use the provided script by running
``` bash
./runExperiments.sh
```

> you may need to grant the appropriate permission using
> chmod u+x runExperiments.sh

 or run them individually or sequentially  :
```bash
go test -v ./query/test -run TestHighReuseReadWriteEnabled
go test -v ./query/test -run TTestHighReuseReadWriteDisabled
go test -v ./query/test -run TestLowReuseReadWriteEnabled
go test -v ./query/test -run TestLowReuseReadWriteDisabled
go test -v ./query/test -run TestHighReuseAppendOnlyEnabled
go test -v ./query/test -run TestHighReuseAppendOnlyDisabled
go test -v ./query/test -run TestHighReuseAppendWriteOnlyEnabled
go test -v ./query/test -run TestHighReuseAppendWriteOnlyDisabled
```

### Saved Metrics Locations

After each test, the metrics database is saved to:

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

## Analyzing Results

### Printing Metrics

Use `get_metrics.py` to query the metrics database. Update the following variables in the script to point to the desired database and operator names:

```python
metric_db_path = "./query/savedresults/high_reuse_readwrite_enabled/metricCollector.db"
source_operator = "testSourceOperator"
stateful_operator = "testStatefulMapper"
sink_operator = "testSink"
```

Run:

```bash
python3 get_metrics.py
```

This prints source output rate, sink input rate, per batch segment breakdown (fetch, process, flush), and total batch time for the specified operator.

To save output to a file, you can redirect output:

```bash
python3 get_metrics.py > high_reuse_readwrite_enabled_results.txt
```

## Key Results Summary

- **High key reuse, read-write**: Cache enabled 7x faster due to deduplication
- **Low key reuse, read-write**: While cache enabled is marginally faster, both strategies perform very similarly
- **High key reuse, append-only + WriteOnly**: Cache disabled is faster and the advantage grows over time as listState accumulates
-----------------------------------------------------------------------------------------
# Instructions to deploy a dataflow


### __1. Define the dataflow__

   Define the streaming query at `user/user.go`. You can start with the example query at `query/examples`.

### __2. Compile__

Compile Coordinator, Worker, Client along with the user-defined query.
```
// cd to root directory of the repo
make
```

### __3. Start Coordinator__

The first step is to start the Coordinator for the system. The Coordinator listening endpoints (i) Control plane addr, (ii) API addr, and (iii) Metric collector addr can be configured in config.yaml file.

```
./bin/coordinator
```

### __4. Start Workers__

Now add Workers to the system. Each Worker can hold 1 task (an instance of the operator), so the total number of Workers added should >= total parallelism of the dataflow. To start each Worker, we need to specify (i) data-plane-port and (ii) state-comm-port as command line parameters.

```
./bin/worker [data-plane-port] [state-comm-port]
```

Each Worker automically register themselves to Coordinator.

### __5. Deploy the dataflow__

To deploy the job, we use Client to request the Coordinator. Since the dataflow is already compiled and embedded within Coordinator and Worker, Client simply notifies the Coordinator to run the job.
```
./bin/client
```
