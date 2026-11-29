package fbhttp

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/jellydator/ttlcache/v3"
)

const uploadCacheTTL = 3 * time.Minute

// uploadLockTTL bounds how long a writer can hold an upload lock. The active
// PATCH refreshes it continuously while streaming, so a slow transfer never
// loses the lock, while a crashed process cannot deadlock the upload forever.
const uploadLockTTL = 30 * time.Second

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

	// GetOffset returns the number of bytes acknowledged for an active upload.
	// It is only advanced by a writer that holds the path lock and only after
	// the bytes have been synced to disk.
	GetOffset(filePath string) (int64, error)

	// SetOffset records the newly acknowledged upload offset.
	SetOffset(filePath string, offset int64)

	// TryLock acquires the exclusive writer lock for one upload path. It
	// returns false when another writer already holds the lock instead of
	// waiting, so concurrent PATCHes fail fast with a conflict and only the
	// same path is serialised.
	TryLock(filePath string) bool

	// Unlock releases the writer lock previously acquired with TryLock.
	Unlock(filePath string)

	// Touch refreshes the TTL for an active upload
	Touch(filePath string)

	// Close cleans up any resources
	Close()
}

// memoryUploadEntry is the value stored for each active upload.
type memoryUploadEntry struct {
	size   int64
	remove func() error
}

// memoryUploadCache is an upload cache for single replica deployments
type memoryUploadCache struct {
	cache   *ttlcache.Cache[string, memoryUploadEntry]
	offsets *ttlcache.Cache[string, int64]

	locksMu sync.Mutex
	locks   map[string]time.Time
	stop    chan struct{}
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
			if remove := item.Value().remove; remove != nil {
				if err := remove(); err != nil {
					fmt.Printf("failed to delete incomplete upload file %q: %v\n", item.Key(), err)
				}
			}
		}
	})
	go cache.Start()

	offsets := ttlcache.New[string, int64]()
	go offsets.Start()

	memoryCache := &memoryUploadCache{
		cache:   cache,
		offsets: offsets,
		locks:   make(map[string]time.Time),
		stop:    make(chan struct{}),
	}
	go memoryCache.reapStaleLocks()
	return memoryCache
}

func (c *memoryUploadCache) Register(filePath string, fileSize int64, remove func() error) {
	c.cache.Set(filePath, memoryUploadEntry{size: fileSize, remove: remove}, uploadCacheTTL)
	c.offsets.Set(filePath, 0, uploadCacheTTL)
	// A fresh registration starts a new upload (the file was just created or
	// truncated), so any writer state left behind by a previous attempt must
	// not block the first PATCH.
	c.releaseLock(filePath)
}

func (c *memoryUploadCache) Complete(filePath string) {
	c.cache.Delete(filePath)
	c.offsets.Delete(filePath)
	c.releaseLock(filePath)
}

func (c *memoryUploadCache) GetLength(filePath string) (int64, error) {
	item := c.cache.Get(filePath)
	if item == nil {
		return 0, fmt.Errorf("no active upload found for the given path")
	}
	return item.Value().size, nil
}

func (c *memoryUploadCache) GetOffset(filePath string) (int64, error) {
	item := c.offsets.Get(filePath)
	if item == nil {
		return 0, fmt.Errorf("no active upload found for the given path")
	}
	return item.Value(), nil
}

func (c *memoryUploadCache) SetOffset(filePath string, offset int64) {
	c.offsets.Set(filePath, offset, uploadCacheTTL)
}

func (c *memoryUploadCache) TryLock(filePath string) bool {
	c.locksMu.Lock()
	defer c.locksMu.Unlock()

	acquiredAt, locked := c.locks[filePath]
	if locked && time.Since(acquiredAt) < uploadLockTTL {
		return false
	}
	c.locks[filePath] = time.Now()
	return true
}

func (c *memoryUploadCache) Unlock(filePath string) {
	c.releaseLock(filePath)
}

func (c *memoryUploadCache) releaseLock(filePath string) {
	c.locksMu.Lock()
	defer c.locksMu.Unlock()
	delete(c.locks, filePath)
}

// reapStaleLocks removes locks whose holder vanished without releasing them,
// mirroring the TTL on the redis lock key.
func (c *memoryUploadCache) reapStaleLocks() {
	ticker := time.NewTicker(uploadLockTTL / 2)
	defer ticker.Stop()

	for {
		select {
		case <-c.stop:
			return
		case now := <-ticker.C:
			c.locksMu.Lock()
			for path, acquiredAt := range c.locks {
				if now.Sub(acquiredAt) >= uploadLockTTL {
					delete(c.locks, path)
				}
			}
			c.locksMu.Unlock()
		}
	}
}

func (c *memoryUploadCache) Touch(filePath string) {
	c.cache.Touch(filePath)
	c.offsets.Touch(filePath)
	// The keep-alive ticker runs while a PATCH is streaming, so refreshing the
	// acquired-at time keeps the lock alive for slow transfers.
	c.locksMu.Lock()
	if _, locked := c.locks[filePath]; locked {
		c.locks[filePath] = time.Now()
	}
	c.locksMu.Unlock()
}

func (c *memoryUploadCache) Close() {
	c.cache.Stop()
	c.offsets.Stop()
	close(c.stop)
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
