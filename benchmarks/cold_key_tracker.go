// cold_key_tracker.go tracks per-key access frequency across a sliding window of batches to identify infrequently accessed "cold" keys.
package benchmarks

import (
	"sync"
)

// ColdKeyTracker maintains a sliding window of recent batch accesses and
// classifies keys as cold when their access count falls below a threshold.
type ColdKeyTracker struct {
	// access_count maps each key to total accesses within the current window
	access_count map[string]int
	// per_batch_keys tracks which keys appeared in each batch for eviction
	per_batch_keys map[int][]string
	window_size    int // number of recent batches to keep
	cold_threshold int // keys accessed fewer times than this are cold
	current_batch  int
	mu             sync.RWMutex
}

// NewColdKeyTracker creates a tracker with the given sliding window size and
// cold classification threshold.
func NewColdKeyTracker(window_size, cold_threshold int) *ColdKeyTracker {
	return &ColdKeyTracker{
		access_count:   make(map[string]int),
		per_batch_keys: make(map[int][]string),
		window_size:    window_size,
		cold_threshold: cold_threshold,
	}
}

// RecordBatchAccesses records the keys accessed in a batch and evicts
// counts that aged out of the window.
func (t *ColdKeyTracker) RecordBatchAccesses(batch_index int, keys []string) {
	t.mu.Lock()
	defer t.mu.Unlock()

	// Record accesses then evict counts that aged out of the window
	t.per_batch_keys[batch_index] = keys
	for _, key := range keys {
		t.access_count[key]++
	}
	t.current_batch = batch_index

	t.evict_old_window(batch_index)
}

// evict_old_window drops per_batch_keys entries for batches older than
// window_size and decrements their access counts.
func (t *ColdKeyTracker) evict_old_window(current_batch int) {
	// Evict counts from batches that have aged out of the sliding window
	cutoff := current_batch - t.window_size

	for batchIdx, keys := range t.per_batch_keys {
		if batchIdx <= cutoff {
			for _, key := range keys {
				t.access_count[key]--
				if t.access_count[key] <= 0 {
					delete(t.access_count, key)
				}
			}
			delete(t.per_batch_keys, batchIdx)
		}
	}
}

// IsCold returns true if the key has been accessed fewer times than the
// cold threshold within the current window.
func (t *ColdKeyTracker) IsCold(key string) bool {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.access_count[key] < t.cold_threshold
}

// GetColdKeys returns all keys currently classified as cold.
func (t *ColdKeyTracker) GetColdKeys() []string {
	t.mu.RLock()
	defer t.mu.RUnlock()

	var coldKeys []string
	for key, count := range t.access_count {
		if count < t.cold_threshold {
			coldKeys = append(coldKeys, key)
		}
	}
	return coldKeys
}

// Stats returns a copy of the current access_count map for logging.
func (t *ColdKeyTracker) Stats() map[string]int {
	t.mu.RLock()
	defer t.mu.RUnlock()

	snapshot := make(map[string]int, len(t.access_count))
	for k, v := range t.access_count {
		snapshot[k] = v
	}
	return snapshot
}
