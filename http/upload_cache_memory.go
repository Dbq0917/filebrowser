package fbhttp

import (
	"context"
	"fmt"
	"time"

	"github.com/jellydator/ttlcache/v3"
)

const uploadCacheTTL = 3 * time.Minute

// UploadCache is an interface for tracking active uploads.
// Allows for different backends (e.g. in-memory or redis)
// to support both single instance and multi replica deployments.
type UploadCache interface {
	// Register stores an upload with its expected file size. remove is called if
	// the upload expires before completion, to delete the partial file; it must
	// route through the uploading user's scoped filesystem so that eviction
	// cannot follow a symlink out of the user's scope.
	Register(filePath string, fileSize int64, remove func() error)

	// Complete removes an upload from the cache
	Complete(filePath string)

	// GetLength returns the expected file size for an active upload
	GetLength(filePath string) (int64, error)

	// Touch refreshes the TTL for an active upload
	Touch(filePath string)

	// Close cleans up any resources
	Close()
}

// memoryUploadEntry is the value stored for each active upload.
type memoryUploadEntry struct {
	size   int64
	remove func() error
	// reserved counts the bytes already charged to the owner's quota for this
	// upload, chunk by chunk. It is refunded when the upload is abandoned and
	// its partial file is evicted.
	reserved int64
	// onExpire runs after the scoped removal when the TTL janitor evicts the
	// entry. It receives the reserved byte count so the owner's quota can be
	// refunded without a second map lookup, which would miss because the entry
	// is already detached by the time eviction callbacks run.
	onExpire func(reserved int64)
}

// memoryUploadCache is an upload cache for single replica deployments
type memoryUploadCache struct {
	cache *ttlcache.Cache[string, memoryUploadEntry]
}

func newMemoryUploadCache() *memoryUploadCache {
	cache := ttlcache.New[string, memoryUploadEntry]()
	cache.OnEviction(func(_ context.Context, reason ttlcache.EvictionReason, item *ttlcache.Item[string, memoryUploadEntry]) {
		if reason == ttlcache.EvictionReasonExpired {
			fmt.Printf("deleting incomplete upload file: \"%s\"\n", item.Key())
			// Delete through the scoped removal callback rather than a raw
			// os.Remove on the cached path, so an ancestor directory swapped for
			// a symlink during the TTL window cannot redirect the delete outside
			// the user's scope.
			entry := item.Value()
			if remove := entry.remove; remove != nil {
				if err := remove(); err != nil {
					fmt.Printf("failed to delete incomplete upload file %q: %v\n", item.Key(), err)
				}
			}
			if entry.onExpire != nil {
				entry.onExpire(entry.reserved)
			}
		}
	})
	go cache.Start()

	return &memoryUploadCache{cache: cache}
}

func (c *memoryUploadCache) Register(filePath string, fileSize int64, remove func() error) {
	c.cache.Set(filePath, memoryUploadEntry{size: fileSize, remove: remove}, uploadCacheTTL)
}

func (c *memoryUploadCache) Complete(filePath string) {
	c.cache.Delete(filePath)
}

func (c *memoryUploadCache) GetLength(filePath string) (int64, error) {
	item := c.cache.Get(filePath)
	if item == nil {
		return 0, fmt.Errorf("no active upload found for the given path")
	}
	return item.Value().size, nil
}

func (c *memoryUploadCache) Touch(filePath string) {
	c.cache.Touch(filePath)
}

// AddReserved records delta additional bytes charged to the upload's quota
// reservation. A negative delta shrinks the reservation (for example when an
// upload completes below its declared length).
func (c *memoryUploadCache) AddReserved(filePath string, delta int64) {
	item := c.cache.Get(filePath)
	if item == nil {
		return
	}
	entry := item.Value()
	entry.reserved += delta
	c.cache.Set(filePath, entry, uploadCacheTTL)
}

// SetOnExpire attaches the quota-refund hook for an upload. Only the in-memory
// cache supports it; the redis cache cannot run process-local eviction
// callbacks, so its callers handle refunds through the explicit TUS DELETE.
func (c *memoryUploadCache) SetOnExpire(filePath string, fn func(reserved int64)) {
	item := c.cache.Get(filePath)
	if item == nil {
		return
	}
	entry := item.Value()
	entry.onExpire = fn
	c.cache.Set(filePath, entry, uploadCacheTTL)
}

// TakeReserved returns the bytes reserved for an upload and clears the entry,
// so a refund happens at most once even if eviction races with completion.
func (c *memoryUploadCache) TakeReserved(filePath string) int64 {
	item := c.cache.Get(filePath)
	if item == nil {
		return 0
	}
	reserved := item.Value().reserved
	c.cache.Delete(filePath)
	return reserved
}

// expireNow runs the same expired-eviction path the background TTL janitor
// would, without waiting out uploadCacheTTL. It is intended for tests that
// need to assert the abandonment cleanup deterministically.
func (c *memoryUploadCache) expireNow(filePath string) {
	item := c.cache.Get(filePath)
	if item == nil {
		return
	}
	// Re-insert with an already-elapsed TTL, then let the janitor collect it.
	entry := item.Value()
	c.cache.Set(filePath, entry, time.Millisecond)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if c.cache.Get(filePath) == nil {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func (c *memoryUploadCache) Close() {
	c.cache.Stop()
}

// NewUploadCache creates a new upload cache.
// If redisURL is empty, an in-memory cache will be used (suitable for single instance deployments).
// Otherwise, Redis will be used for the cache (suitable for multi-instance deployments).
// The redisURL can include credentials, e.g. redis://user:pass@host:port
func NewUploadCache(redisURL string) (UploadCache, error) {
	if redisURL != "" {
		return newRedisUploadCache(redisURL)
	}
	return newMemoryUploadCache(), nil
}
