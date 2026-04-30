# Cross-Batch Presentation Script

## Slide 1: Cross-Batch Architecture for Simple State

Our main goal with cross-batch caching was to reduce redundant backend reads without sacrificing correctness. In the original batch model, every batch would fetch its state, process, flush, and then effectively start over on the next batch. That worked, but it was wasteful when the same keys kept reappearing.

So in our architecture, the worker processes batch `N` while also asynchronously prefetching state for batch `N+1`. The operator extracts the keys it expects to need, and the `StateClient` prepares an exact batch context. That context is important because it tracks the exact generation, state IDs, and deduplicated keys for that batch.

For safety, prefetched data never writes directly into the live cache. Instead, it’s stored separately and only used if it exactly matches the next batch. If anything changes, like the key set or generation, we ignore the prefetch and fall back to the backend. During prepare, prefetched values only fill missing entries, so they can’t overwrite newer local state.

Then during processing, the operator reads and mutates local cached state, and at flush time we only write dirty entries back. Clean entries stay cached across batches, deleted entries are removed, and eviction is bounded by capacity. So the backend remains the source of truth, while the cache is just a safe optimization.

## Slide 2: Window State and End-to-End Pipeline

For window state, the pipeline is very similar, but instead of just keying by user key, we key by the pair `(key, windowStart)` or pane start. That matters because windows have a lifecycle: they accumulate state, emit on watermark, and then need to be deleted safely.

The same cross-batch idea applies here: prefetch the next batch’s window state, validate it with an exact-match context, reconcile only missing entries, and process locally. The main extra challenge is deletion and eviction, because old windows and panes expire over time. We handled that by binding flush and delete operations to the active prepared batch context, so a background prefetch can’t interfere with what gets flushed or deleted. Deleted windows are immediately removed from cache, which prevents stale results from being reused later.

In practice, this architecture paid off mostly by cutting fetch cost. In the PebbleDB high key reuse case, average per-batch latency dropped from about 3.96 ms in normal batch mode to 2.56 ms in cross-batch mode. In the TiKV high key reuse case, fetch time dropped dramatically, from about 1.49 ms on average to just 0.072 ms, and total latency improved from 30.81 ms to 27.66 ms. So the big takeaway is that cross-batch caching preserved correctness while substantially reducing repeated state access overhead.
