# Cross-Batch Caching Architecture and Safety

## HoloStream Team 5

This document explains the current cross-batch flow as implemented now, what changed from the original batch cache behavior, and how correctness and data safety are maintained.

---

## 1. Executive Summary

Cross-batch caching changes HoloStream from a per-batch cache reset model into a persistent, reuse-oriented cache model.

In the old batch flow:
1. Fetch state for the current batch.
2. Process the batch.
3. Flush updates.
4. Clear or replace the cache on the next batch.

In the current cross-batch flow:
1. Keep cached state across batch boundaries.
2. Optionally prefetch the next batch's state in the background.
3. Reuse cached state whenever possible.
4. Fetch only missing entries from the backend.
5. Flush only dirty entries.
6. Keep clean entries in cache after flush.
7. Remove deleted entries from cache after flush.
8. Evict entries when capacity is exceeded.

The result is lower backend read pressure when keys or windows repeat across adjacent batches.

---

## 2. Why We Added It

The original batch cache was still wasteful in two important cases:
1. High overlap across batches: the same keys were fetched again every batch even though the operator had just used them.
2. Append-only or reuse-heavy workloads: the system repeatedly paid backend read cost for state it likely already had locally.

Cross-batch caching addresses this by turning the cache into a persistent structure instead of a single-batch scratchpad.

---

## 3. Main Architecture

The cross-batch design has four main layers.

### 3.1 Worker layer

The worker is responsible for triggering asynchronous prefetch.

When the worker receives batch `N`:
1. It spawns `AssignedTask.Prefetch()` if `PrefetchBatch` is enabled.
2. It then processes batch `N` normally.

Code:
- `worker/worker.go:91-100`

This is intentionally simple. The worker does not understand state structure or cache policy.

### 3.2 Operator layer

Each stateful operator:
1. Extracts the keys or `(key, windowStart)` pairs needed for the batch.
2. Tracks a monotonically increasing `batchGeneration`.
3. Calls `PrepareSimpleStateBatch(...)` or `PrepareWindowStateBatch(...)` before processing.
4. Reads state locally through `GetSimpleState(...)` or `GetWindowState(...)`.
5. Flushes after processing.
6. Implements `Prefetch()` to peek the next batch and warm its state.

Operators with explicit prefetch support include:
- `StatefulMapper`
- `StatefulFlatmap`
- `StatefulMapper2`
- `TumblingWindow`
- `SlidingWindow`
- `Join`
- `CustomWindowJoin`

Representative code:
- `api/dataflow/statefulMap.go:85-97`
- `api/dataflow/statefulMap.go:186-212`
- `api/dataflow/statefulFlatmap.go:85-90`
- `api/dataflow/tumblingWindow.go:183-189`
- `api/dataflow/tumblingWindow.go:446-470`
- `api/dataflow/slidingWindow.go:154-157`
- `api/dataflow/slidingWindow.go:530-554`

### 3.3 StateClient layer

`StateClient` is the real control point for cross-batch behavior.

It owns:
1. The registered per-state caches.
2. The active prepared batch context.
3. Prefetched-but-not-yet-consumed batch results.
4. The prepare/fetch/flush logic.
5. Exact-match rules for when prefetched data may be used.

Code:
- `api/stateClient/stateClient.go:74-131`

### 3.4 State cache layer

There are two concrete cache implementations:
1. `SimpleStateCache`: keyed by user key.
2. `WindowStateCache`: keyed by `(key, windowStart)`.

These caches hold:
1. State values.
2. Dirty/clean/deleted state flags.
3. Eviction policy state.
4. Flush classification logic.

Code:
- `api/stateClient/stateCache/simpleStateCache.go`
- `api/stateClient/stateCache/windowStateCache.go`

---

## 4. Configuration Changes

Cross-batch behavior is controlled by config.

Relevant fields:
- `StateCacheMode`
- `PrefetchBatch`
- `CrossBatchCacheCapacity`
- `CrossBatchEvictionPolicy`

Code:
- `internal/configuration/config.go:86-94`

Current repo config:
- `config.yaml:77-85`

Current default behavior in repo config:
- `StateCacheMode: cross-batch`
- `PrefetchBatch: true`
- `CrossBatchCacheCapacity: 1000`
- `CrossBatchEvictionPolicy: lru`

Important setup behavior:
- When `StateCacheMode` is `cross-batch`, `StateClient.Setup(...)` forces `PrefetchBatch = true`.

Code:
- `api/stateClient/stateClient.go:203-207`
- test: `api/stateClient/stateClient_setup_test.go:12-30`

---

## 5. What Changed in the Implementation

### 5.1 Added explicit cache modes

The system now supports:
- `disabled`
- `batch`
- `cross-batch`

Code:
- `api/stateClient/stateClient.go:37-43`

This formalized the previous behavior and made cross-batch a first-class execution mode.

### 5.2 Added persistent cache reuse across batches

Instead of resetting the cache every batch, cross-batch mode:
1. Checks whether requested entries already exist in cache.
2. Fetches only misses.
3. Retains clean entries after flush.

Code:
- simple: `stateClient.go:382-443`, `1089-1203`, `1494-1586`
- window: `stateClient.go:564-623`, `699-729`, `1813-1896`

### 5.3 Added exact-match batch contexts

Each prepare or prefetch now builds a batch context that captures:
- generation
- ordered state IDs
- deduplicated keys
- bucket IDs
- serialized keys
- for window state, deduplicated window start times

Code:
- simple context: `stateClient.go:45-57`, `246-280`
- window context: `stateClient.go:59-72`, `445-493`

This is a major architectural change because flush and delete operations can now be tied back to the exact batch that was prepared.

### 5.4 Added explicit prefetch artifacts

Prefetch does not directly write into the live cache.
Instead, it stores a separate prefetched result object:
- `prefetchedSimple`
- `prefetchedWindow`

Code:
- `stateClient.go:111-115`
- `stateClient.go:625-649`
- `stateClient.go:749-773`

This prevents background prefetch from corrupting the active processing state.

### 5.5 Added active context binding

After `Prepare...Batch(...)`, the built context is installed as the active context.
Later flush and delete operations use that exact context instead of relying on mutable global fetch state.

Code:
- active simple context: `stateClient.go:776-796`
- active window context: `stateClient.go:652-672`
- flush entry points: `stateClient.go:1313-1328`, `1948-1963`

This is one of the most important safety improvements.

### 5.6 Added strict multi-state miss semantics

A key is only considered a cache hit if all requested states for that key are present.
Likewise for a window pair.

Code:
- simple: `stateClient.go:387-399`, `1128-1141`
- window: `stateClient.go:570-583`

This prevents partial-state inconsistency for multi-state operators.

### 5.7 Added post-flush retention and cleanup

After successful flush in cross-batch mode:
1. Updated entries are marked clean.
2. Deleted entries are removed from cache.
3. Retained entries stay available for future hits.

Code:
- simple: `stateClient.go:1277-1292`, `1558-1571`
- window: `stateClient.go:1661-1680`, `1867-1881`

### 5.8 Added deletion-aware window helpers

Window state has explicit delete helpers that now cooperate with active context and cache cleanup:
- `DeleteAllAndFlush()`
- `DeleteManyAndFlush(...)`

Code:
- `stateClient.go:1898-1942`
- `stateClient.go:2072-2099`

This matters for tumbling and sliding windows because windows and panes age out over time.

### 5.9 Added capacity-based eviction

The code now supports:
- `lru`
- `random`

Code:
- simple cache setup: `simpleStateCache.go:34-46`
- window cache setup: `windowStateCache.go:34-45`

Important note:
- The older design doc `CROSS_BATCH_CACHING.md` says there is no general eviction policy.
- That statement is now stale. The implementation does include capacity-based eviction.

---

## 6. End-to-End Runtime Flow

### 6.1 Batch `N` arrives

The worker receives a `BatchWorkUnit`.

Code:
- `worker/worker.go:88-100`

### 6.2 Prefetch for batch `N+1`

If enabled, the worker asynchronously calls `AssignedTask.Prefetch()`.

Each stateful operator:
1. Peeks the next batch without consuming it.
2. Extracts the relevant keys or window identities.
3. Computes `nextGeneration`.
4. Calls `PrefetchSimpleStateBatch(...)` or `PrefetchWindowStateBatch(...)`.

Representative code:
- simple: `statefulMap.go:186-212`
- tumbling: `tumblingWindow.go:446-470`
- sliding: `slidingWindow.go:530-554`

### 6.3 Prefetch builds an exact context

The state client:
1. Builds a batch context.
2. Fetches serialized state values from the backend.
3. Stores the result as a prefetched artifact.
4. Keeps only the newest generation.

Code:
- simple prefetch: `stateClient.go:853-868`
- window prefetch: `stateClient.go:731-747`
- publish newest generation: `stateClient.go:625-633`, `749-757`

### 6.4 Batch `N` prepare

Before operator logic runs, the operator calls prepare.

Prepare does:
1. Build the exact context for the current batch.
2. Check whether the prefetched result exactly matches.
3. Reconcile prefetched values into cache only for missing entries.
4. Fetch remaining misses from the backend.
5. Install the prepared context as the active flush context.

Code:
- simple: `stateClient.go:825-850`
- window: `stateClient.go:699-729`

### 6.5 Process using local cache

The operator reads state from cache and mutates it in place.

Representative code:
- simple mapper: `statefulMap.go:104-113`
- tumbling window: `tumblingWindow.go:201-218`
- sliding window: `slidingWindow.go:161-177`

### 6.6 Flush

After processing:
1. Dirty entries are classified into overwrite / merge / delete.
2. The backend is updated.
3. Surviving entries are marked clean.
4. Deleted entries are evicted from cache.
5. Capacity eviction may run.

Code:
- simple flush: `stateClient.go:1494-1586`
- window flush: `stateClient.go:1813-1896`

---

## 7. Sequence Diagrams

### 7.1 Simple state flow

```mermaid
sequenceDiagram
    autonumber
    participant W as Worker
    participant O as Stateful Operator
    participant SC as StateClient
    participant C as SimpleStateCache
    participant SS as StateService

    W->>O: Prefetch() for next batch N+1
    O->>O: Peek next batch
    O->>SC: PrefetchSimpleStateBatch(keys, stateIDs, nextGeneration)
    SC->>SC: Build simple batch context
    SC->>SS: GetManyMultiState(prefetch keys)
    SS-->>SC: Serialized values
    SC->>SC: Store prefetchedSimple artifact only

    W->>O: ProcessBatch(batch N)
    O->>O: Extract keys and increment generation
    O->>SC: PrepareSimpleStateBatch(keys, stateIDs, generation)
    SC->>SC: Build exact context for batch N
    SC->>SC: Check exact-match prefetched artifact

    alt Exact prefetch match exists
        SC->>C: Reconcile prefetched values into cache only if missing
        opt Capacity eviction triggers dirty entry
            SC->>SS: SetOne / MergeOne / DeleteOne (evicted dirty state)
        end
    end

    SC->>C: Check which keys are already cached

    alt Some keys missing
        SC->>SS: GetManyMultiState(miss keys only)
        SS-->>SC: Serialized miss values
        SC->>C: Insert miss values
        opt Capacity eviction triggers dirty entry
            SC->>SS: SetOne / MergeOne / DeleteOne (evicted dirty state)
        end
    end

    SC->>SC: Install active simple context
    O->>SC: GetSimpleState(stateID, key)
    SC->>C: Read local state
    C-->>SC: State value
    SC-->>O: Mutable state handle
    O->>O: Run UDF and mutate state

    O->>SC: FlushSimpleState()
    SC->>SC: Use active prepared context
    SC->>C: Classify dirty entries

    alt Overwrites exist
        SC->>SS: SetManyMultiState(...)
    end

    alt Merge writes exist
        SC->>SS: MergeManyMultiState(...)
    end

    alt Deletes exist
        SC->>SS: DeleteMany(...)
    end

    SC->>C: Mark retained entries clean
    SC->>C: Evict deleted entries from cache
    SC->>C: Run capacity eviction if needed
    SC->>SC: Clear active context
```

### 7.2 Window state flow

```mermaid
sequenceDiagram
    autonumber
    participant W as Worker
    participant O as Window Operator
    participant SC as StateClient
    participant C as WindowStateCache
    participant SS as StateService

    W->>O: Prefetch() for next batch N+1
    O->>O: Peek next batch
    O->>O: Derive (key, windowStart/paneStart) pairs
    O->>SC: PrefetchWindowStateBatch(keys, starts, stateIDs, nextGeneration)
    SC->>SC: Build window batch context
    SC->>SS: GetManyMultiState(prefetch pairs)
    SS-->>SC: Serialized values
    SC->>SC: Store prefetchedWindow artifact only

    W->>O: ProcessBatch(batch N)
    O->>O: Extract keys + window starts and increment generation
    O->>SC: PrepareWindowStateBatch(keys, starts, stateIDs, generation)
    SC->>SC: Build exact window context
    SC->>SC: Check exact-match prefetched artifact

    alt Exact prefetch match exists
        SC->>C: Reconcile prefetched windows only if missing
        opt Capacity eviction triggers dirty window
            SC->>SS: SetOne / MergeOne / DeleteOne (evicted dirty window state)
        end
    end

    SC->>C: Check which windows are already cached

    alt Some windows missing
        SC->>SS: GetManyMultiState(miss pairs only)
        SS-->>SC: Serialized miss values
        SC->>C: Insert miss windows
        opt Capacity eviction triggers dirty window
            SC->>SS: SetOne / MergeOne / DeleteOne (evicted dirty window state)
        end
    end

    SC->>SC: Install active window context
    O->>SC: GetWindowState(stateID, key, windowStart)
    SC->>C: Read local window state
    C-->>SC: Window state value
    SC-->>O: Mutable state handle
    O->>O: Aggregate record into window state

    O->>SC: FlushWindowState()
    SC->>SC: Use active prepared context
    SC->>C: Classify dirty window entries

    alt Overwrites exist
        SC->>SS: SetManyMultiState(...)
    end

    alt Merge writes exist
        SC->>SS: MergeManyMultiState(...)
    end

    alt Deletes exist
        SC->>SS: DeleteMany(...)
    end

    SC->>C: Mark retained windows clean
    SC->>C: Evict deleted windows from cache
    SC->>C: Run capacity eviction if needed
    SC->>SC: Clear active context

    opt Watermark-driven cleanup
        O->>SC: DeleteAllAndFlush() or DeleteManyAndFlush(...)
        SC->>SS: Delete expired windows/panes
        SC->>C: Remove deleted windows from cache immediately
    end
```

---

## 8. Data Safety Model

This is the core of the presentation story.

Cross-batch caching is only useful if the persistent cache never returns unsafe or stale data.

The current implementation protects correctness in several ways.

### 8.1 Prefetch does not mutate active cache directly

Prefetch stores fetched data separately instead of writing into the live cache.

Why this matters:
- A background prefetch for batch `N+1` cannot overwrite or clear the working set for batch `N`.
- The active batch continues using its prepared local state safely.

Evidence:
- `TestPrefetchSimpleKeepsCacheUnchanged`
- `TestPrefetchWindowKeepsCacheUnchanged`

Code:
- `api/stateClient/prefetch_correctness_test.go:10-40`
- `api/stateClient/prefetch_correctness_test.go:72-102`

### 8.2 Prefetch is exact-match only

A prefetched result is only consumed if:
- generation matches
- state IDs match
- ordered deduped keys match
- for windows, ordered deduped window starts also match

Why this matters:
- No stale or mismatched prefetch may be accidentally used for the wrong batch.
- If the next batch shape changes, the system falls back to backend fetch.

Code:
- `stateClient.go:296-317`
- `stateClient.go:508-529`

Evidence:
- stale generation test:
  - `api/stateClient/stateClient_correctness_test.go:282-315`

### 8.3 Prefetched values only fill gaps

During prepare, prefetched data is reconciled into cache only if the requested entry is still missing.

Why this matters:
- If the operator already has a more recent local copy, local state wins.
- Prefetch cannot overwrite locally modified state.

Code:
- simple reconcile: `stateClient.go:798-823`
- window reconcile: `stateClient.go:674-697`

Evidence:
- `TestPrefetchSimpleDoesNotOverwriteExistingCacheOnPrepare`
- `TestPrefetchWindowDoesNotOverwriteExistingCacheOnPrepare`

### 8.4 Flush is bound to the prepared batch

After prepare, the context becomes active.
Flush and delete operations use that exact context.

Why this matters:
- A background prefetch for batch `N+1` cannot change which keys or windows are flushed for batch `N`.
- Flush uses the same deduped key set and serialized key set that were prepared.

Evidence:
- `TestSimplePrefetchDoesNotOverrideActiveFlushContext`
- `TestWindowPrefetchDoesNotOverrideActiveFlushContext`

Code:
- active context logic: `stateClient.go:652-672`, `776-796`
- flush entry points: `stateClient.go:1317-1322`, `1952-1957`

### 8.5 Strict all-states-or-miss semantics

For multi-state operators, a key is only a hit if every requested state is present.

Why this matters:
- Avoids mixed reads where one state ID is cached and another is silently missing.
- Guarantees consistent multi-state access.

Evidence:
- `TestCrossBatchSimpleFetchMissesWhenAnyRequestedStateMissing`
- `TestCrossBatchWindowFetchMissesWhenAnyRequestedStateMissing`

### 8.6 Deleted entries are explicitly removed from the persistent cache

After delete flush:
- simple deleted keys are evicted
- deleted windows are evicted

Why this matters:
- A deleted backend entry cannot linger in cache and become a stale hit in later batches.

Evidence:
- `TestCrossBatchSimpleStateEvictsDeletedKeys`
- `TestCrossBatchWindowStateEvictsDeletedWindows`
- `TestWindowDeleteManyUsesActiveContext`

### 8.7 Clean marking prevents repeated writes

After successful flush, retained entries are marked clean.

Why this matters:
- The same value is not re-flushed every batch unless it is mutated again.
- This is important for both correctness and throughput.

Evidence:
- `TestCrossBatchWindowStateMarksCleanAfterFlush`

### 8.8 Backend remains source of truth

The persistent in-memory cache is an optimization, not an authority.
Whenever an entry is missing, the backend is fetched.
Whenever dirty state is flushed, the backend is updated.

This means:
- cache loss degrades performance, not correctness
- cold start and post-eviction behavior remain correct

---

## 9. Eviction and Safety

The implementation now has bounded cross-batch caching.

### 9.1 Eviction policies

Supported policies:
- `lru`
- `random`

Code:
- `simpleStateCache.go:34-46`
- `windowStateCache.go:34-45`

### 9.2 When eviction happens

Entries are inserted during cross-batch prepare/reconcile.
Eviction may happen:
- on insertion when capacity is exceeded
- after flush cleanup when `EvictIfNeeded()` runs

### 9.3 Simple-state dirty eviction protection

Simple-state cross-batch fetch/reconcile captures the evicted value and calls `handleSimpleEviction(...)`.

That helper:
1. Detects whether the evicted state is updated, appended, or deleted.
2. Flushes that state to the backend if needed.
3. Marks it clean afterward.

Code:
- `stateClient.go:356-380`
- `stateClient.go:428-431`
- `stateClient.go:815-818`

This is an explicit data-safety mechanism for simple state.

### 9.4 Window-state eviction safety

Window-state dirty eviction is now handled explicitly, matching simple state.

The previous implementation discarded the eviction return value from `PutWindowStateFromSerialized`, relying on workflow ordering to ensure evicted entries were always clean. While that ordering held in practice, it was fragile.

The current implementation adds:
- `EvictWindowIfNeeded()` on `WindowStateCache` returning `(WindowCacheKey[K], any, bool)` — preserves the full `(key, windowStart)` compound key that `EvictIfNeeded()` was losing
- `WindowEvictionAwareCache[K]` interface with `PutWindowStateFromSerializedAndGetWindowEviction(...)` — separate from `StateCache[K]` so the shared interface is unchanged
- `handleWindowEviction(stateID, key, windowStart, val)` in `StateClient` — encodes the compound key via `encodeWindowKey` and flushes dirty/deleted entries to the backend before they are dropped

Both `fetchWindowStateCrossBatchFromContext` and `reconcileWindowPrefetchResult` now type-assert to `WindowEvictionAwareCache[K]` and call `handleWindowEviction` on eviction.

Code:
- `stateCache.go:33-37` — `WindowEvictionAwareCache` interface
- `windowStateCache.go:85-113` — `EvictWindowIfNeeded`, `EvictIfNeeded` wrapper
- `windowStateCache.go:291-315` — `PutWindowStateFromSerializedAndGetWindowEviction`
- `stateClient.go:382-411` — `handleWindowEviction`
- `stateClient.go:413-417` — `windowEvictionAwareCache` helper
- `stateClient.go:645-658` — fetch cross-batch path
- `stateClient.go:730-743` — reconcile prefetch path

---

## 10. Window-Specific Flow

Window operators add one more concern: window lifecycle.

### 10.1 Tumbling windows

Flow:
1. Prepare window state for `(key, windowStart)`.
2. Aggregate into the window state.
3. Flush.
4. On watermark, fetch closed windows.
5. Emit results.
6. Delete closed windows with `DeleteAllAndFlush()`.

Code:
- `api/dataflow/tumblingWindow.go:176-231`
- `api/dataflow/tumblingWindow.go:245-281`

### 10.2 Sliding windows

Flow:
1. Prepare pane state for `(key, paneStart)`.
2. Aggregate into panes.
3. Flush.
4. On watermark, fetch all panes needed to fire windows.
5. Emit merged output.
6. Delete only panes that are no longer needed using `DeleteManyAndFlush(...)`.

Code:
- `api/dataflow/slidingWindow.go:147-181`
- `api/dataflow/slidingWindow.go:184-253`

Safety significance:
- pane/window deletion is coordinated with the active prepared context
- deleted panes are removed from cache immediately in the active-context delete path

---

## 11. Test Coverage

The implementation has both unit-level and end-to-end validation.

### 11.1 StateClient safety and correctness tests

These cover:
- exact-match prefetch consumption
- stale prefetch rejection
- active flush context isolation
- delete eviction behavior
- multi-state miss semantics
- many-batch retention
- duplicate key deduplication

Files:
- `api/stateClient/stateClient_crossbatch_test.go`
- `api/stateClient/prefetch_correctness_test.go`
- `api/stateClient/stateClient_correctness_test.go`

### 11.2 Setup tests

These verify:
- cross-batch mode forces `PrefetchBatch = true`
- batch and disabled modes do not force prefetch

File:
- `api/stateClient/stateClient_setup_test.go`

### 11.3 End-to-end correctness tests

These deploy the full pipeline and verify all records are processed under:
- `disabled`
- `batch`
- `cross-batch`

They also test:
- low reuse
- append-only
- write-only
- different worker counts
- batch overlap and small-cache scenarios

File:
- `query/test/e2e_correctness_test.go`

Important overlap/capacity tests:
- `TestCorrectnessNoneOverlap`
- `TestCorrectnessPartialOverlap`
- `TestSmallCache`

### 11.4 Performance tests

These compare all three cache strategies across:
- high vs low reuse
- readwrite vs appendonly
- overlap settings
- high-rate input
- cache capacity and eviction policy scenarios

File:
- `query/test/performance_suite_test.go`

---

## 12. Differences From the Older Design Doc

The file `CROSS_BATCH_CACHING.md` is still useful, but it is not fully up to date.

What it still gets right:
- persistent cache across batches
- exact-match prefetching
- active context binding
- deleted-entry eviction
- strict hit/miss semantics

What is now outdated:
- it says there is no general eviction policy
- current code does implement capacity-based eviction with `lru` and `random`

Presentation note:
- do not present the old doc as the full truth
- present the current code as the authoritative implementation

---

## 13. Limitations and Honest Caveats

These are worth including in a presentation Q&A slide.

### 13.1 Prefetch is exact-match, not predictive

If the next batch differs in deduped key order, state IDs, generation, or window starts, the prefetched result is ignored.

Tradeoff:
- strong correctness
- less flexibility

### 13.2 Only newest prefetched generation is kept

Older prefetched results are superseded.

Tradeoff:
- simpler bookkeeping
- only one-step lookahead

### 13.3 ~~Window dirty eviction handling is less explicit than simple-state handling~~

This limitation no longer applies. Window state now has `handleWindowEviction(...)` with the same explicit flush-on-evict guarantee as simple state. See section 9.4.

### 13.4 Cache safety depends on `StateClient` protocol being followed

Operators must:
1. prepare before reading
2. flush after mutation
3. use delete helpers correctly for window cleanup

The code is designed around that contract.

---

## 14. One-Slide Presentation Summary

Cross-batch caching introduces three major ideas:

1. Persistent cache across batches
- reuse state instead of refetching every batch

2. Exact-match asynchronous prefetch
- worker triggers prefetch for the next batch
- prefetched data is only consumed if the later batch matches exactly

3. Safety through context binding and cleanup
- flush is tied to the exact prepared batch
- cached entries are marked clean after flush
- deleted entries are evicted
- multi-state access uses all-or-nothing cache hit rules
- simple-state eviction explicitly protects dirty data

This turns the cache from a per-batch scratch structure into a bounded, correctness-aware reuse layer.

---

## 15. Suggested Presentation Structure

1. Motivation
2. Old batch flow
3. New cross-batch flow
4. Worker/operator/StateClient/cache responsibilities
5. Prepare vs prefetch vs flush
6. Data safety guarantees
7. Window-specific behavior
8. Eviction and limitations
9. Test coverage
10. Results / performance
