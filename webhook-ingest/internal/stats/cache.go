// Package stats keeps a hot-path, in-memory view of per-account call totals.
//
// The durable copy of these numbers lives in Postgres; this cache exists so
// the stats endpoint does not hit the database on every read.
package stats

import "sync"

// AccountStats is a point-in-time view of one account's totals.
type AccountStats struct {
	CallCount        int64
	TotalDurationSec int64
}

// Cache holds per-account running totals.
type Cache struct {
	mu sync.RWMutex
	m  map[string]AccountStats
}

// NewCache returns an empty cache.
func NewCache() *Cache {
	return &Cache{m: make(map[string]AccountStats)}
}

// Get returns a snapshot of an account's totals. Unknown accounts read as zero.
func (c *Cache) Get(accountID string) AccountStats {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.m[accountID]
}

// Record folds one completed call into an account's running totals.
func (c *Cache) Record(accountID string, durationSec int) {
	c.mu.Lock()
	defer c.mu.Unlock()

	s := c.m[accountID]
	s.CallCount++
	s.TotalDurationSec += int64(durationSec)
	c.m[accountID] = s
}

// Replace overwrites the cache with a snapshot. Values are copied so the
// caller cannot mutate cache internals through the input map.
func (c *Cache) Replace(accounts map[string]AccountStats) {
	c.mu.Lock()
	defer c.mu.Unlock()

	next := make(map[string]AccountStats, len(accounts))
	for id, st := range accounts {
		next[id] = st
	}
	c.m = next
}
