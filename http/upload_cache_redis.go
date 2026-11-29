package fbhttp

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log"
	"strconv"
	"sync"

	"github.com/redis/go-redis/v9"
)

// unlockScript deletes the lock key only when it still holds this client's
// token, so an expired lock taken over by another writer is never released by
// the old holder.
var unlockScript = redis.NewScript(`
if redis.call("get", KEYS[1]) == ARGV[1] then
	return redis.call("del", KEYS[1])
end
return 0
`)

// redisUploadCache is an upload cache for multi replica deployments
type redisUploadCache struct {
	client *redis.Client

	tokensMu sync.Mutex
	tokens   map[string]string
}

func newRedisUploadCache(redisURL string) (*redisUploadCache, error) {
	if redisURL == "" {
		return nil, fmt.Errorf("redis URL is required")
	}

	opts, err := redis.ParseURL(redisURL)
	if err != nil {
		return nil, fmt.Errorf("invalid redis URL: %w", err)
	}

	client := redis.NewClient(opts)

	// Test connection
	if err := client.Ping(context.Background()).Err(); err != nil {
		return nil, fmt.Errorf("failed to connect to redis: %w", err)
	}

	return &redisUploadCache{
		client: client,
		tokens: make(map[string]string),
	}, nil
}

func (c *redisUploadCache) filePathKey(filePath string) string {
	return "filebrowser:upload:" + filePath
}

func (c *redisUploadCache) offsetKey(filePath string) string {
	return c.filePathKey(filePath) + ":offset"
}

func (c *redisUploadCache) lockKey(filePath string) string {
	return c.filePathKey(filePath) + ":lock"
}

// Register stores the upload length. The scoped removal callback is unused by
// the redis backend, which does not delete partial files on eviction.
func (c *redisUploadCache) Register(filePath string, fileSize int64, _ func() error) {
	ctx := context.Background()
	pipe := c.client.TxPipeline()
	pipe.Set(ctx, c.filePathKey(filePath), fileSize, uploadCacheTTL)
	pipe.Set(ctx, c.offsetKey(filePath), 0, uploadCacheTTL)
	// The new upload's file was just created or truncated, so stale writer
	// state from a previous attempt must not block its first PATCH.
	pipe.Del(ctx, c.lockKey(filePath))
	_, err := pipe.Exec(ctx)
	if err != nil {
		log.Printf("failed to register upload in redis cache: %v", err)
	}
}

func (c *redisUploadCache) Complete(filePath string) {
	ctx := context.Background()
	pipe := c.client.TxPipeline()
	pipe.Del(ctx, c.filePathKey(filePath))
	pipe.Del(ctx, c.offsetKey(filePath))
	pipe.Del(ctx, c.lockKey(filePath))
	_, err := pipe.Exec(ctx)
	if err != nil {
		log.Printf("failed to complete upload in redis cache: %v", err)
	}
	c.clearToken(filePath)
}

func (c *redisUploadCache) GetLength(filePath string) (int64, error) {
	result, err := c.client.Get(context.Background(), c.filePathKey(filePath)).Result()
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return 0, fmt.Errorf("no active upload found for the given path")
		}
		return 0, fmt.Errorf("redis error: %w", err)
	}

	size, err := strconv.ParseInt(result, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid upload length in cache: %w", err)
	}

	c.Touch(filePath)

	return size, nil
}

func (c *redisUploadCache) GetOffset(filePath string) (int64, error) {
	result, err := c.client.Get(context.Background(), c.offsetKey(filePath)).Int64()
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return 0, fmt.Errorf("no active upload found for the given path")
		}
		return 0, fmt.Errorf("redis error: %w", err)
	}
	return result, nil
}

func (c *redisUploadCache) SetOffset(filePath string, offset int64) {
	err := c.client.Set(context.Background(), c.offsetKey(filePath), offset, uploadCacheTTL).Err()
	if err != nil {
		log.Printf("failed to update upload offset in redis cache: %v", err)
	}
}

func (c *redisUploadCache) TryLock(filePath string) bool {
	token, err := newLockToken()
	if err != nil {
		log.Printf("failed to create upload lock token: %v", err)
		return false
	}

	acquired, err := c.client.SetArgs(context.Background(), c.lockKey(filePath), token, redis.SetArgs{
		Mode: "NX",
		TTL:  uploadLockTTL,
	}).Result()
	if err != nil {
		log.Printf("failed to acquire upload lock: %v", err)
		return false
	}
	if acquired == "" {
		return false
	}

	c.tokensMu.Lock()
	c.tokens[filePath] = token
	c.tokensMu.Unlock()
	return true
}

func (c *redisUploadCache) Unlock(filePath string) {
	token, ok := c.consumeToken(filePath)
	if !ok {
		return
	}
	if err := unlockScript.Run(context.Background(), c.client, []string{c.lockKey(filePath)}, token).Err(); err != nil {
		log.Printf("failed to release upload lock: %v", err)
	}
}

func (c *redisUploadCache) Touch(filePath string) {
	ctx := context.Background()
	pipe := c.client.Pipeline()
	pipe.Expire(ctx, c.filePathKey(filePath), uploadCacheTTL)
	pipe.Expire(ctx, c.offsetKey(filePath), uploadCacheTTL)

	// The keep-alive ticker only runs while this replica holds the lock and is
	// streaming; renewing the lock TTL here lets slow transfers outlive the
	// initial TTL without weakening the crash recovery bound.
	c.tokensMu.Lock()
	token, holdsLock := c.tokens[filePath]
	c.tokensMu.Unlock()
	if holdsLock {
		pipe.SetArgs(ctx, c.lockKey(filePath), token, redis.SetArgs{
			Mode: "XX",
			TTL:  uploadLockTTL,
		})
	}

	if _, err := pipe.Exec(ctx); err != nil {
		log.Printf("failed to touch upload in redis cache: %v", err)
	}
}

func newLockToken() (string, error) {
	raw := make([]byte, 16)
	if _, err := rand.Read(raw); err != nil {
		return "", err
	}
	return hex.EncodeToString(raw), nil
}

func (c *redisUploadCache) consumeToken(filePath string) (string, bool) {
	c.tokensMu.Lock()
	defer c.tokensMu.Unlock()
	token, ok := c.tokens[filePath]
	delete(c.tokens, filePath)
	return token, ok
}

func (c *redisUploadCache) clearToken(filePath string) {
	c.tokensMu.Lock()
	defer c.tokensMu.Unlock()
	delete(c.tokens, filePath)
}

func (c *redisUploadCache) Close() {
	c.client.Close()
}
