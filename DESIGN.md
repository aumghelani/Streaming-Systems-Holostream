# CS551 - Group 5: Optimizing Cache Management Strategies in HoloStream

**Team Members:**\
Audrey Ballarin · Sanyam Sunil Jain · Akash Sivanandan · Brian Choi · Aum Ghelani



## Problem Statement

<!-- What is the problem? Why does it matter? Who benefits when it's solved? -->
The current Holostream cache management approach is not as efficient as it could be. For each input batch, the state is fetched from the state backend, put in the cache, worked on and updated, and then the cached state is flushed back to the state backend.

While this batch caching reduces backend I/O compared to per-record access by loading state into an in-memory map and minimizing potentially expensive reads and writes to PebbleDB, this caching behavior may not be as beneficial in certain workloads. 

In particular, for append-only workloads, existing state is fetched from Pebble and loaded into cache at the start of every batch despite the operator never reading it during processing. For workloads where the same keys are needed across multiple batches, the cache is flushed after every batch regardless, forcing a redundant fetch of the same state at the start of the next batch. 

We want to try better cache management strategies mainly focused on increasing throughput and decreasing latency. For this we will try the two techniques:
1. operator-controlled cache-disabling
2. Cross batch pre-fetching

## Proposed Solution

<!-- What is the approach? What specific tools/languages/frameworks will you use and why? -->
### Cache disabling

As a first incremental step, we propose to bypass the cache layer entirely, skipping key deduplication and bulk fetching. Instead, for each record, the operator fetches the state for that record's key directly from Pebble, applies the update, and writes it back before moving to the next record. 

Building on this, we aim to extend cache bypassing to a per-key level through selective disabling based on key access patterns.

The operator will decide when it is better to bypass the caching layer and directly fetch and send to the state backend. It will do this only when we are dealing with certain "cold keys".

"Cold keys" would be those keys that are rare, and not seen as frequently. For these keys, it does not make sense to be storing the state for this in cache. So, it will be only for these keys that we will skip the caching layer and directly go to the state backend.

These cold keys will be stored in a data structure and updated with each new batch. Cold keys would generally be:
- least often used key
- or the least recently used keys

The optimal size of this datastrecture will need to be emperically tested.

### Cross batch pre-fetching

As a first incremental solution, we propose a persistent cache strategy where the cache map is no longer cleared after each batch cycle. A defined capacity is set to prevent unbounded memory growth as keys accumulate across batches. When a new batch arrives, the operator checks the cache for each required key before issuing a read to Pebble, only performing a lookup for keys not already present in the cache. Once the cache reaches its defined capacity, entries are evicted using a simple random eviction policy to make room for incoming keys.

Building on this, we aim to extend the strategy with more advanced eviction and prefetching behavior.

While an operator is processing an input batch N, it will be beneficial to pre-fetch the state for batch N+1 in the background, so that when processing for N finishes, the state for N+1 is ready.

To achieve this it will be beneficial for the operator to already have required keys from batch N+1 when it has received N. This can be made sure by the upstream operator. 

The upstream operator will hold for two batches `N` and `N+1`. While it is processing `N`, it will calculate the deduplicated keys for `N+1` and asynchronously send it downstream. The downstream operator will store this key work unit in a map (maps the received batch `N` to the keys for the next batch `N+1`). So, when the downstream operator receives batch `N`, it knows the keys to fetch the state for, for batch `N+1` in the background.

The actual difference in latency for this will need to be experimentally studied

## Expectations

<!-- What are the expected effects? What alternatives did you consider? -->
In situations where there are many "cold keys", by disabling the cache we expect a reduction in the time that operators would have spent managing the cache, and that this would result in higher throughput measured in processed records output per second. 

For cross-batch prefetching, we expect that the state access latency will decrease for batch N+1 / subsequent batches becuase when the operator is ready to move to processing batch N+1, much of the state (ie the keys that overlapped with the preceding batch) will already be available locally; there is less delay in accessing the backend. We also expect the overall end-to-end latency to decrease due to the overlap in state fetching with batch processing. 

## Experimental Plan

<!-- What measurements/experiments will you run? What datasets/workloads?
     Where will you deploy? How will results confirm or deny your hypotheses? -->

We will start with a basic improvement over the existing Holostream cache management and work our way towards more complex policies and and our posposed solutions by the end.

### Implementation until midterm

We will first modify Holostream to support cache disabling as a static, user-defined flag before the stream system starts. We will use the Holostream MetricCollector for measuring the difference in performance between caching and fetching from the state backend directly. 

If it is done early and with ease, we will also try implementing basic cache policy. The cache will not be flushed back to the state backend for the next input batch. Instead, we will keep the cache between input batches, and flush only those states based on a simple policy like Least recently used or flushing a random set of states. The performance of each policy will be measured with Metrics Collector.

We will run the same data stream workload twice under identical conditions, once with cache disabling enabled and once with the default caching behavior, to directly compare the performance of each.

The artificial stream will consist of keyed records where each record contains a key and a state value, generated at a fixed rate. We plan to vary two independent conditions, the ratio of unique keys to total records per batch and whether the workload is append-only or read-heavy. We will also vary batch size across both conditions.

Improved latency and throughput under low key reuse workloads when caching is disabled would support our hypothesis that cache population incurs unnecessary overhead in these scenarios. Similarly, improved performance under append-only workloads would support our hypothesis that fetching existing state into cache is wasteful when it is never read during processing.

### After midterm

We will begin implementation of the proposed ideas for cache disabling and cross batch caching in parallel. Part of the team will try to implement the cache-disabling on a per operator basis using the concept of "cold keys". 

Another team will implement the cross batch prefetching strategy.

For cross-batch caching, we will follow the same experimental setup as detailed previously, varying the degree of key overlap across consecutive batches and cache capacity size. 

High key overlap across consecutive batches would mean the persistent cache avoids redundant state fetches from Pebble, and improved latency and throughput under these conditions would support our hypothesis.

<!-- cluster? When would that be applicable?>

## Success Indicators

<!-- What are the intermediate milestones and how will you know they're complete?
     What does project success look like? -->
Success indicator will be better throughput (events processed per minute) and latency (time spend per event/batch). For now, the memory requirement will not be something we will specifically be looking to improve, but we will study the impact of it.


## Task Assignment

<!-- How are tasks broken down and assigned? What can be done in parallel?
     What are each member's strengths and how do you complement each other? -->
To prioritize the midterm goal of implementing cache disabling, we are breaking down immediate tasks as

1. Implementing a cacheEnabled flag and then modifying GetSimpleState and GetWindowState. Audrey, Sanyam, and Akash are currently working in parallel on implementing this, discussing approaches.  

2. Deciding which metrics to use for evaluation and create a benchmark; this can be done in parallel with the cacheEnabled flag implementation & handling. To begin with, we've determined that MetricCollector already provides throughput rate via output rate, which we will use. For cache disabling, we also want to implement additional per-batch metrics; one of these would be the time between a batch fetch call and the batch flush. Aum and Brian are working on developing our per-batch time metric. 

3. Testing the cache disabling implementation for correctness, for instance on the PA1 taxi streaming query. Naturally this has to happen after the cache disabling mechanism has been implemented. Correctness ideally includes fetching the correct number of keys, the cacheEnabled flag working as intended, and handling of missing keys (the current cache implementation handles missing keys by storing them as empty state in cache).

4. Evaluating the cache disabling implementation on our chosen metrics. This has to happen after the cache disabling is implemented and functioning correctly / as expected. The evaluation will compared metrics with cache disabled vs cache enabled. 


Original task breakdown: 
Sanyam Jain: Cross batch pre-fetching and caching policies.\
Audrey Ballarin: Cache disabling flag & MetricCollector setup\
Brian Choi: Cache bypass, Correctness unit tests.\
Akash Sivanandan: Implentation of the stress tests and synthetic streams,
running and visualising ablations\
Aum Ghelani: Cold key detection & Experimental workload benchmarking.
