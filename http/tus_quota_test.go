package fbhttp

import (
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/filebrowser/filebrowser/v2/storage"
	"github.com/filebrowser/filebrowser/v2/users"
)

// tusQuotaFixture wires a TUS server whose single user has an explicit quota
// and returns the live upload cache so tests can drive eviction directly.
func tusQuotaFixture(t *testing.T, quota int64) (*tusTestFixture, *storage.Storage, *memoryUploadCache) {
	t.Helper()

	root := t.TempDir()
	userScope := filepath.Join(root, "user")
	if err := os.MkdirAll(userScope, 0o755); err != nil {
		t.Fatal(err)
	}

	key := []byte("test-signing-key")
	perm := users.Permissions{Create: true, Modify: true, Delete: true}
	st := scopedUserStorage(t, userScope, perm, key)

	u, err := st.Users.Get("", false, uint(1))
	if err != nil {
		t.Fatal(err)
	}
	u.Quota = quota
	if err := st.Users.Update(u, "Quota"); err != nil {
		t.Fatal(err)
	}

	cache := newMemoryUploadCache()
	t.Cleanup(cache.Close)
	srv := newTusTestServer(t, st, cache)

	fixture := &tusTestFixture{
		srv:    srv,
		client: srv.Client(),
		token:  signToken(t, perm, key),
		scope:  userScope,
	}
	return fixture, st, cache
}

func tusUsage(t *testing.T, st *storage.Storage) int64 {
	t.Helper()
	u, err := st.Users.Get("", false, uint(1))
	if err != nil {
		t.Fatal(err)
	}
	return u.DiskUsage
}

// Chunks are reserved one at a time: the first chunk that would cross the
// quota is rejected with 507 and nothing it carried stays charged, while the
// already-accepted chunks keep their bytes accounted.
func TestTusPatchReservesPerChunkAndRejectsOverQuota(t *testing.T) {
	f, st, _ := tusQuotaFixture(t, 100)

	// Declared total (200) exceeds the quota (100); each chunk still fits the
	// remaining upload length, so rejection can only come from the quota.
	uploadURL := f.create(t, "chunked.bin", 200)

	// 60 bytes fit and are written.
	res, _ := f.patch(t, uploadURL, 0, testPayload(60))
	res.Body.Close()
	if res.StatusCode != http.StatusNoContent {
		t.Fatalf("first chunk status = %d", res.StatusCode)
	}
	if got := tusUsage(t, st); got != 60 {
		t.Fatalf("usage after first chunk = %d, want 60", got)
	}

	// A 50-byte chunk has only 40 of quota headroom: refused before writing,
	// reservation rolled back in full, and the upload offset is untouched.
	res, _ = f.patch(t, uploadURL, 60, testPayload(50))
	body, _ := io.ReadAll(res.Body)
	res.Body.Close()
	if res.StatusCode != http.StatusInsufficientStorage {
		t.Fatalf("over-quota chunk status = %d body=%q, want 507", res.StatusCode, body)
	}
	if got := tusUsage(t, st); got != 60 {
		t.Fatalf("usage after rejected chunk = %d, want 60 (leaked reservation?)", got)
	}

	// 40 bytes now fit and bring usage exactly to the quota.
	res, _ = f.patch(t, uploadURL, 60, testPayload(40))
	res.Body.Close()
	if res.StatusCode != http.StatusNoContent {
		t.Fatalf("final chunk status = %d", res.StatusCode)
	}
	if got := tusUsage(t, st); got != 100 {
		t.Fatalf("usage after completion = %d, want 100", got)
	}
}

// An abandoned upload (cache entry expires, partial file evicted) must refund
// every byte its chunks reserved, so usage drops back instead of only growing.
func TestTusEvictionRefundsReservedChunks(t *testing.T) {
	f, st, cache := tusQuotaFixture(t, 1000)

	uploadURL := f.create(t, "abandoned.bin", 1000)
	res, _ := f.patch(t, uploadURL, 0, testPayload(250))
	res.Body.Close()
	if res.StatusCode != http.StatusNoContent {
		t.Fatalf("chunk status = %d", res.StatusCode)
	}
	if got := tusUsage(t, st); got != 250 {
		t.Fatalf("usage after chunk = %d, want 250", got)
	}

	// Abandonment fires the eviction callback registered at creation, which
	// removes the partial file through the scoped filesystem and hands back
	// the reserved bytes. The cache keys entries by the scoped virtual path
	// (FileInfo.RealPath of a scoped filesystem), not the absolute OS path.
	partialPath := filepath.Join(f.scope, "abandoned.bin")
	if _, err := os.Stat(partialPath); err != nil {
		t.Fatalf("partial file missing before eviction: %v", err)
	}

	cache.expireNow("/abandoned.bin")

	if _, err := os.Stat(partialPath); err == nil {
		t.Fatal("partial file still present after eviction")
	}
	if got := tusUsage(t, st); got != 0 {
		t.Fatalf("usage after eviction = %d, want 0 (reserved bytes not refunded)", got)
	}
}

// Overwriting an existing TUS upload with a smaller length refunds the old
// file's bytes up front; the shorter new file then only charges its own size.
func TestTusOverrideRefundsOldSize(t *testing.T) {
	f, st, _ := tusQuotaFixture(t, 100)

	// Initial 50-byte file completed in one chunk.
	first := f.create(t, "same.bin", 50)
	res, _ := f.patch(t, first, 0, testPayload(50))
	res.Body.Close()
	if res.StatusCode != http.StatusNoContent {
		t.Fatalf("initial upload status = %d", res.StatusCode)
	}
	if got := tusUsage(t, st); got != 50 {
		t.Fatalf("usage after initial upload = %d, want 50", got)
	}

	// Re-create the same name with override and a 20-byte length.
	req, _ := http.NewRequest(http.MethodPost, f.srv.URL+"/api/tus/same.bin?override=true", http.NoBody)
	req.Header.Set("X-Auth", f.token)
	req.Header.Set("Upload-Length", strconv.Itoa(20))
	postRes, err := f.client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	io.Copy(io.Discard, postRes.Body)
	postRes.Body.Close()
	if postRes.StatusCode != http.StatusCreated {
		t.Fatalf("override create status = %d", postRes.StatusCode)
	}

	// The old 50 bytes are refunded before any new chunk arrives.
	if got := tusUsage(t, st); got != 0 {
		t.Fatalf("usage after override create = %d, want 0 (old bytes not refunded)", got)
	}

	second := postRes.Header.Get("Location")
	res, _ = f.patch(t, f.srv.URL+second, 0, testPayload(20))
	res.Body.Close()
	if res.StatusCode != http.StatusNoContent {
		t.Fatalf("smaller upload status = %d", res.StatusCode)
	}
	if got := tusUsage(t, st); got != 20 {
		t.Fatalf("usage after smaller upload = %d, want 20 (difference not applied?)", got)
	}
}
