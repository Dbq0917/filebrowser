package diskcache

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/spf13/afero"
	"github.com/stretchr/testify/require"
)

func TestFileCache(t *testing.T) {
	ctx := context.Background()
	const (
		key            = "key"
		value          = "some text"
		newValue       = "new text"
		cacheRoot      = "/cache"
		cachedFilePath = "a/62/a62f2225bf70bfaccbc7f1ef2a397836717377de"
	)

	fs := afero.NewMemMapFs()
	cache := New(fs, "/cache")

	// store new key
	err := cache.Store(ctx, key, []byte(value))
	require.NoError(t, err)
	checkValue(ctx, t, fs, filepath.Join(cacheRoot, cachedFilePath), cache, key, value)

	// update existing key
	err = cache.Store(ctx, key, []byte(newValue))
	require.NoError(t, err)
	checkValue(ctx, t, fs, filepath.Join(cacheRoot, cachedFilePath), cache, key, newValue)

	// delete key
	err = cache.Delete(ctx, key)
	require.NoError(t, err)
	exists, err := afero.Exists(fs, filepath.Join(cacheRoot, cachedFilePath))
	require.NoError(t, err)
	require.False(t, exists)
}

// renameFailingFs makes Rename fail the first failTimes calls with the
// configured error, then delegates to the wrapped filesystem.
type renameFailingFs struct {
	afero.Fs

	mu        sync.Mutex
	failTimes int
	failErr   error
	calls     int
}

var errSharingViolation = errors.New("simulated sharing violation")

func newTestCache(fs afero.Fs) *FileCache {
	cache := New(fs, "/cache")
	cache.isRenameRetryable = func(err error) bool {
		return errors.Is(err, errSharingViolation) || isRenameRetryableError(err)
	}
	return cache
}

func (r *renameFailingFs) Rename(oldname, newname string) error {
	r.mu.Lock()
	r.calls++
	shouldFail := r.calls <= r.failTimes
	err := r.failErr
	r.mu.Unlock()

	if shouldFail {
		return err
	}
	return r.Fs.Rename(oldname, newname)
}

func (r *renameFailingFs) reset(failTimes int) {
	r.mu.Lock()
	r.failTimes = failTimes
	r.calls = 0
	r.mu.Unlock()
}

func TestFileCacheLoadNeverSeesPartialFile(t *testing.T) {
	ctx := context.Background()
	cache := newTestCache(afero.NewMemMapFs())

	const key = "thumb"
	values := [][]byte{
		[]byte(strings.Repeat("a", 4096)),
		[]byte(strings.Repeat("b", 8192)),
		[]byte(strings.Repeat("c", 2048)),
	}

	require.NoError(t, cache.Store(ctx, key, values[0]))

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for round := 0; round < 100; round++ {
				got, ok, err := cache.Load(ctx, key)
				require.NoError(t, err)
				require.True(t, ok)
				require.Contains(t, values, got, "Load must only see complete files")
			}
		}()
	}

	for round := 1; round < 200; round++ {
		require.NoError(t, cache.Store(ctx, key, values[round%len(values)]))
	}
	wg.Wait()
}

func TestFileCacheStoreRetriesRetryableRename(t *testing.T) {
	ctx := context.Background()
	base := afero.NewMemMapFs()
	fs := &renameFailingFs{Fs: afero.NewBasePathFs(base, "/cache"), failTimes: 3, failErr: errSharingViolation}
	cache := newTestCache(fs)

	require.NoError(t, cache.Store(ctx, "key", []byte("first")))
	fs.reset(3)

	require.NoError(t, cache.Store(ctx, "key", []byte("second")))

	got, ok, err := cache.Load(ctx, "key")
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, "second", string(got))

	fs.mu.Lock()
	require.GreaterOrEqual(t, fs.calls, 4)
	fs.mu.Unlock()

	requireNoTempFiles(t, base, "/cache")
}

func TestFileCacheStoreKeepsOldFileWhenRenameKeepsFailing(t *testing.T) {
	ctx := context.Background()
	base := afero.NewMemMapFs()
	fs := &renameFailingFs{
		Fs:        afero.NewBasePathFs(base, "/cache"),
		failTimes: 1,
		failErr:   errSharingViolation,
	}
	cache := newTestCache(fs)

	require.NoError(t, cache.Store(ctx, "key", []byte("old")))
	fs.reset(renameMaxAttempts + 1)

	err := cache.Store(ctx, "key", []byte("new"))
	require.Error(t, err)

	got, ok, loadErr := cache.Load(ctx, "key")
	require.NoError(t, loadErr)
	require.True(t, ok)
	require.Equal(t, "old", string(got), "the previous complete file must stay usable")

	requireNoTempFiles(t, base, "/cache")
}

func TestFileCacheStoreDoesNotRetryNonRetryableRename(t *testing.T) {
	ctx := context.Background()
	fs := &renameFailingFs{
		Fs:        afero.NewBasePathFs(afero.NewMemMapFs(), "/cache"),
		failTimes: 1,
		failErr:   os.ErrPermission,
	}
	cache := newTestCache(fs)

	err := cache.Store(ctx, "key", []byte("value"))
	require.Error(t, err)
	require.True(t, errors.Is(err, os.ErrPermission))

	fs.mu.Lock()
	require.Equal(t, 1, fs.calls)
	fs.mu.Unlock()
}

func TestFileCacheLockShardsAreBoundedAndStable(t *testing.T) {
	cache := newTestCache(afero.NewMemMapFs())

	require.Equal(t, lockShards, len(cache.locks))

	seen := map[*sync.Mutex]struct{}{}
	for i := 0; i < 10000; i++ {
		key := fmt.Sprintf("thumbnail:%d", i)
		lock := cache.getScopedLocks(key)
		require.Same(t, lock, cache.getScopedLocks(key))
		seen[lock] = struct{}{}
	}
	require.Len(t, seen, lockShards, "no per-key mutexes may be allocated")
}

func TestFileCacheConcurrentStress(t *testing.T) {
	ctx := context.Background()
	cache := newTestCache(afero.NewMemMapFs())

	const keys = 32
	var wg sync.WaitGroup
	for worker := 0; worker < 8; worker++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				key := fmt.Sprintf("key-%d", (worker+i)%keys)
				value := []byte(fmt.Sprintf("worker-%d-round-%d", worker, i))
				require.NoError(t, cache.Store(ctx, key, value))

				got, ok, err := cache.Load(ctx, key)
				require.NoError(t, err)
				require.True(t, ok)
				require.NotEmpty(t, got)
			}
		}(worker)
	}
	wg.Wait()
}

func requireNoTempFiles(t *testing.T, fs afero.Fs, root string) {
	t.Helper()
	require.NoError(t, afero.Walk(fs, root, func(path string, _ os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		require.False(t, strings.Contains(filepath.Base(path), ".tmp-"),
			"temporary file left behind: %s", path)
		return nil
	}))
}

func checkValue(ctx context.Context, t *testing.T, fs afero.Fs, fileFullPath string, cache *FileCache, key, wantValue string) {
	t.Helper()
	// check actual file content
	b, err := afero.ReadFile(fs, fileFullPath)
	require.NoError(t, err)
	require.Equal(t, wantValue, string(b))

	// check cache content
	b, ok, err := cache.Load(ctx, key)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, wantValue, string(b))
}
