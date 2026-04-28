# Cross-Batch Caching Flow

## Overview

Cross-batch caching keeps state in the in-memory `StateClient` cache across batch boundaries instead of clearing it after every batch. The goal is to avoid redundant backend reads when the same keys or windows appear again in later batches.

The current implementation supports both:

- simple state keyed by user key
- window state keyed by `(key, windowStart)`

It also supports exact-match prefetch for the next batch and targeted eviction of deleted entries after a successful flush.

## Enabling Cross-Batch Mode

Cross-batch caching is enabled by setting `StateCacheMode` to `cross-batch`.

During `Setup()`:

- the mode is parsed and stored in the `StateClient`
- `PrefetchBatch` is enabled automatically when cross-batch mode is active
- each registered state cache is initialized with the correct serializers

This setup happens in `api/stateClient/stateClient.go`.

## Core Idea

In batch mode, the cache is populated for one batch and then replaced on the next fetch.

In cross-batch mode, the cache is retained across batches, and the state client changes its behavior to:

1. reuse cached state when possible
2. fetch only missing entries from the backend
3. keep clean entries after flush
4. evict entries that were deleted and successfully flushed

There is no general TTL, LRU, or capacity-based eviction in the current implementation.

## Batch Context Construction

Before a batch is processed, the state client builds a batch context that captures the exact state access pattern for that batch.

For simple state, the context contains:

- deduplicated keys
- requested state IDs
- bucket IDs
- serialized keys per state
- a generation number used for exact prefetch matching

For window state, the context contains:

- deduplicated `(key, windowStart)` pairs
- requested state IDs
- bucket IDs
- serialized keys per state
- a generation number used for exact prefetch matching

This context is later reused by flush and delete operations so they act on the same logical batch that was prepared.

## Prefetch Flow

Cross-batch mode supports explicit prefetch of the next batch through:

- `PrefetchSimpleStateBatch(...)`
- `PrefetchWindowStateBatch(...)`

Prefetch works as follows:

1. Build an exact batch context for the future batch.
2. Fetch serialized values from the backend using that context.
3. Store the prefetched result separately from the active batch state.
4. Keep only the newest prefetched result by generation.

Important details:

- Prefetch does not mutate the active processing context.
- Prefetch does not directly overwrite cache contents.
- Prefetched results are only consumed later if the next prepared batch matches exactly.

For simple state, exact match means the same:

- generation
- ordered state IDs
- ordered deduplicated keys

For window state, exact match also includes:

- ordered deduplicated window start times

## Prepare / Fetch Flow

Normal fetch calls go through the prepare path:

- `FetchSimpleState(...)` calls `PrepareSimpleStateBatch(...)`
- `FetchWindowState(...)` calls `PrepareWindowStateBatch(...)`

In cross-batch mode, prepare does the following:

1. Build the batch context.
2. Try to consume a prefetched result for the exact same context.
3. Reconcile prefetched values into the cache, but only for entries that are still missing.
4. Check which requested entries are already in cache.
5. Fetch only the remaining misses from the backend.
6. Insert fetched values into the cache.
7. Install the prepared batch as the active context for a later flush.

This is the main behavior change from batch mode. Instead of repopulating the full cache each time, cross-batch mode only fills the gaps.

## Cache Hit / Miss Semantics

The cache hit rules are intentionally strict.

For simple state:

- a key is treated as a cache hit only if every requested state ID for that key is already cached

For window state:

- a `(key, windowStart)` pair is treated as a cache hit only if every requested state ID for that pair is already cached

If any requested state is missing, the whole logical key or pair is treated as a miss and is fetched from the backend.

This keeps multi-state access consistent and avoids mixing cached state for one state ID with backend-fetched state for another.

## Active Context Binding

After prepare completes, the built context is stored as the active batch context.

This matters because flush and delete operations should apply to the exact batch that was prepared, even if a prefetch for a later batch has already happened.

The active context is cleared after the corresponding flush or delete call completes.

## State Access During Processing

Once a batch has been prepared, operator code reads state directly from the in-memory cache through:

- `GetSimpleState(...)`
- `GetWindowState(...)`

At this point, the cache already contains:

- retained entries from previous batches
- exact-match prefetched entries that were reconciled in
- newly fetched backend misses for the current batch

## Flush Flow

After processing, the operator calls:

- `FlushSimpleState()`
- `FlushWindowState()`

In cross-batch mode, flush uses the active prepared context when one exists. This guarantees that flush operates on the same deduplicated keys, serialized keys, bucket IDs, and window start times that were prepared earlier.

The flush logic groups changes into three categories:

- overwrite writes
- merge writes
- deletes

The exact classification comes from the cache implementations:

- `GetSimpleStateFlushData(...)`
- `GetWindowStateFlushData(...)`

The state client then batches those requests to the backend using the appropriate state service APIs.

## Post-Flush Cache Behavior

After a successful cross-batch flush:

- retained entries are marked clean
- retained entries stay in cache for future batches
- deleted entries are evicted from cache

This gives the cache the behavior we want for reuse:

- unchanged state can be reused as a later cache hit
- modified state remains available locally without being reflushed immediately
- deleted state does not linger and cause stale hits

For simple state, deleted keys are removed from the cache with `DeleteSimpleState(...)`.

For window state, deleted `(key, windowStart)` pairs are removed with `DeleteWindowState(...)`. If that was the last cached window for a key, the outer key entry is removed as well.

## Delete Helpers For Window State

Window state also has explicit delete helpers:

- `DeleteAllAndFlush()`
- `DeleteManyAndFlush(...)`

When an active prepared context exists, these helpers use that context directly. In the active-context path, they also remove the deleted windows from the in-memory cache immediately after issuing the backend delete.

This preserves cross-batch cache correctness for later batches.

## What The Current Implementation Does Not Do

The current cross-batch implementation does not implement any general cache eviction policy such as:

- TTL expiration
- LRU eviction
- random eviction
- size-based or capacity-based eviction

The cache is therefore retained across batches until:

- entries are explicitly deleted and flushed
- a different cache mode is used
- the process or task is reset

## Summary

The current cross-batch caching flow is:

1. Enable `cross-batch` mode.
2. Build an exact context for each batch.
3. Optionally prefetch the next batch by context and generation.
4. On prepare, consume matching prefetched data if available.
5. Fetch only remaining misses from the backend.
6. Process using the local cache.
7. Flush only dirty entries.
8. Mark retained entries clean.
9. Evict deleted entries from cache.

This gives the system a persistent, reuse-oriented cache across batches without introducing a broader eviction policy.
