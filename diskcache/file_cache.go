package diskcache

import (
	"context"
	"crypto/sha1"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/spf13/afero"
)

// lockShards is the fixed size of the segmented lock table. Bounding the
// table keeps its memory footprint constant instead of growing one mutex
// per cache key for the lifetime of the process.
const lockShards = 64

const (
	// renameMaxAttempts bounds the retries when an atomic rename fails
	// because the destination is still open by a reader (Windows).
	renameMaxAttempts = 10
	renameRetryDelay  = 5 * time.Millisecond
)

type FileCache struct {
	fs afero.Fs

	// segmented per-key locks: keys hash onto a fixed set of mutexes, so the
	// lock table no longer grows with the number of cached files. Distinct
	// keys landing on the same shard briefly contend with each other.
	locks [lockShards]sync.Mutex

	// isRenameRetryable reports whether a failed rename is worth retrying.
	// It is a field so the platform-specific behaviour can be overridden
	// in tests.
	isRenameRetryable func(error) bool
}

func New(fs afero.Fs, root string) *FileCache {
	return &FileCache{
		fs:                afero.NewBasePathFs(fs, root),
		isRenameRetryable: isRenameRetryableError,
	}
}

func (f *FileCache) Store(_ context.Context, key string, value []byte) error {
	mu := f.getScopedLocks(key)
	mu.Lock()
	defer mu.Unlock()

	fileName := f.getFileName(key)
	if err := f.fs.MkdirAll(filepath.Dir(fileName), 0700); err != nil {
		return err
	}

	tmp, err := afero.TempFile(f.fs, filepath.Dir(fileName), "."+filepath.Base(fileName)+".tmp-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	cleanup := func() {
		_ = tmp.Close()
		_ = f.fs.Remove(tmpName)
	}

	if _, err := tmp.Write(value); err != nil {
		cleanup()
		return err
	}
	if err := tmp.Sync(); err != nil {
		cleanup()
		return err
	}
	if err := tmp.Close(); err != nil {
		_ = f.fs.Remove(tmpName)
		return err
	}

	// Publish the complete file atomically: readers only ever observe the
	// old file or the fully written new one, never a truncated in-between
	// state. On Windows a rename can fail while the destination is held
	// open by a reader; retry briefly and otherwise keep the existing file.
	for attempt := 0; ; attempt++ {
		err = f.fs.Rename(tmpName, fileName)
		if err == nil {
			return nil
		}
		if attempt >= renameMaxAttempts || !f.isRenameRetryable(err) {
			_ = f.fs.Remove(tmpName)
			return fmt.Errorf("rename cache file %q: %w", fileName, err)
		}
		time.Sleep(renameRetryDelay)
	}
}

func (f *FileCache) Load(_ context.Context, key string) (value []byte, exist bool, err error) {
	// No lock is needed: Store only publishes files through an atomic
	// rename, so opening the path always yields a complete file.
	r, ok, err := f.open(key)
	if err != nil || !ok {
		return nil, ok, err
	}
	defer r.Close()

	value, err = io.ReadAll(r)
	if err != nil {
		return nil, false, err
	}
	return value, true, nil
}

func (f *FileCache) Delete(_ context.Context, key string) error {
	mu := f.getScopedLocks(key)
	mu.Lock()
	defer mu.Unlock()

	fileName := f.getFileName(key)
	if err := f.fs.Remove(fileName); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

func (f *FileCache) open(key string) (afero.File, bool, error) {
	fileName := f.getFileName(key)
	file, err := f.fs.Open(fileName)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, false, nil
		}
		return nil, false, err
	}

	return file, true, nil
}

// getScopedLocks returns the fixed-shard mutex guarding a key.
func (f *FileCache) getScopedLocks(key string) *sync.Mutex {
	return &f.locks[f.lockShard(key)]
}

func (f *FileCache) lockShard(key string) byte {
	hasher := sha1.New()
	_, _ = hasher.Write([]byte(key))
	return hasher.Sum(nil)[0] % lockShards
}

func (f *FileCache) getFileName(key string) string {
	hasher := sha1.New()
	_, _ = hasher.Write([]byte(key))
	hash := hex.EncodeToString(hasher.Sum(nil))
	return fmt.Sprintf("%s/%s/%s", hash[:1], hash[1:3], hash)
}
