package fbhttp

import (
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"
)

// slowBody feeds its data one byte per tick. The handler only finishes once
// every byte has been copied, so while this body is still feeding, the writer
// lock is guaranteed to be held and a racing PATCH has to take the conflict
// path.
type slowBody struct {
	data    []byte
	pos     int
	tick    <-chan time.Time
	release chan struct{}
}

func newSlowBody(data []byte, tick <-chan time.Time) *slowBody {
	return &slowBody{
		data:    data,
		tick:    tick,
		release: make(chan struct{}),
	}
}

func (b *slowBody) Read(p []byte) (int, error) {
	if b.pos >= len(b.data) {
		return 0, io.EOF
	}
	select {
	case <-b.release:
		n := copy(p, b.data[b.pos:])
		b.pos += n
		return n, nil
	case <-b.tick:
	}
	p[0] = b.data[b.pos]
	b.pos++
	return 1, nil
}

func (b *slowBody) Close() error {
	select {
	case <-b.release:
	default:
		close(b.release)
	}
	return nil
}

// Two PATCHes for the same upload path must not run as concurrent writers.
// The request arriving while another chunk is still streaming is rejected with
// 409 instead of appending the same offset a second time, and the final file
// must contain exactly one copy of the data.
func TestTusConcurrentPatchesConflictAndSerialize(t *testing.T) {
	const chunkSize = 32 * 1024
	const fileSize = chunkSize * 2

	f := newTusTestFixture(t)
	payload := testPayload(fileSize)
	uploadURL := f.create(t, "parallel.bin", fileSize)

	ticker := time.NewTicker(time.Millisecond)
	t.Cleanup(ticker.Stop)
	body := newSlowBody(payload[:chunkSize], ticker.C)
	blockedReq, err := http.NewRequest(http.MethodPatch, uploadURL, body)
	if err != nil {
		t.Fatal(err)
	}
	blockedReq.Header.Set("X-Auth", f.token)
	blockedReq.Header.Set("Content-Type", "application/offset+octet-stream")
	blockedReq.Header.Set("Upload-Offset", "0")

	firstResult := make(chan *http.Response, 1)
	go func() {
		res, err := f.client.Do(blockedReq)
		if err != nil {
			t.Errorf("blocked PATCH: %v", err)
		}
		firstResult <- res
	}()

	realPath := filepath.Join(f.scope, "parallel.bin")
	waitForPartialFile(t, realPath)

	// A second writer for the same path at the same offset must fail fast.
	res, _ := f.patch(t, uploadURL, 0, payload[:chunkSize])
	respBody, _ := io.ReadAll(res.Body)
	res.Body.Close()
	if res.StatusCode != http.StatusConflict {
		t.Fatalf("concurrent PATCH: status %d body %q, want 409", res.StatusCode, respBody)
	}

	// Let the slow request drain the rest of its chunk and complete normally.
	close(body.release)
	firstRes := <-firstResult
	io.Copy(io.Discard, firstRes.Body)
	firstRes.Body.Close()
	if firstRes.StatusCode != http.StatusNoContent {
		t.Fatalf("blocked PATCH: status %d, want 204", firstRes.StatusCode)
	}

	// The lock is released again; a client that resynced via HEAD resumes at
	// the acknowledged offset and the remaining chunk is accepted serially.
	res, _ = f.patch(t, uploadURL, chunkSize, payload[chunkSize:])
	io.Copy(io.Discard, res.Body)
	res.Body.Close()
	if res.StatusCode != http.StatusNoContent {
		t.Fatalf("serial PATCH at offset %d: status %d, want 204", chunkSize, res.StatusCode)
	}

	got, err := os.ReadFile(realPath)
	if err != nil {
		t.Fatalf("read uploaded file: %v", err)
	}
	if len(got) != fileSize {
		t.Fatalf("file size = %d, want %d (concurrent writer duplicated data?)", len(got), fileSize)
	}
	if string(got) != string(payload) {
		t.Fatal("uploaded file differs from the source payload")
	}
}

// After the lock is released, a PATCH presenting an offset the writer already
// moved past has to be rejected against the cached offset, rather than
// appending again.
func TestTusStaleOffsetRejectedAfterWriterAdvanced(t *testing.T) {
	const chunkSize = 16 * 1024

	f := newTusTestFixture(t)
	payload := testPayload(chunkSize * 2)
	uploadURL := f.create(t, "stale.bin", len(payload))

	res, _ := f.patch(t, uploadURL, 0, payload[:chunkSize])
	io.Copy(io.Discard, res.Body)
	res.Body.Close()
	if res.StatusCode != http.StatusNoContent {
		t.Fatalf("first PATCH: status %d, want 204", res.StatusCode)
	}

	res, _ = f.patch(t, uploadURL, 0, payload[:chunkSize])
	respBody, _ := io.ReadAll(res.Body)
	res.Body.Close()
	if res.StatusCode != http.StatusConflict {
		t.Fatalf("stale offset PATCH: status %d body %q, want 409", res.StatusCode, respBody)
	}

	got, err := os.ReadFile(filepath.Join(f.scope, "stale.bin"))
	if err != nil {
		t.Fatalf("read uploaded file: %v", err)
	}
	if len(got) != chunkSize {
		t.Fatalf("file size = %d, want %d", len(got), chunkSize)
	}
}

// The in-memory cache serialises writers per path, tracks the acknowledged
// offset, and resets both on a fresh registration.
func TestMemoryUploadCacheLockAndOffset(t *testing.T) {
	cache := newMemoryUploadCache()
	t.Cleanup(cache.Close)

	cache.Register("/a.bin", 100, nil)

	if offset, err := cache.GetOffset("/a.bin"); err != nil || offset != 0 {
		t.Fatalf("initial offset = %d, %v; want 0, nil", offset, err)
	}
	if !cache.TryLock("/a.bin") {
		t.Fatal("first TryLock should succeed")
	}
	if cache.TryLock("/a.bin") {
		t.Fatal("second TryLock while held should fail")
	}
	// Locks are per path: a different upload must not be blocked.
	cache.Register("/b.bin", 50, nil)
	if !cache.TryLock("/b.bin") {
		t.Fatal("TryLock for a different path should succeed")
	}

	cache.SetOffset("/a.bin", 40)
	if offset, err := cache.GetOffset("/a.bin"); err != nil || offset != 40 {
		t.Fatalf("offset after SetOffset = %d, %v; want 40, nil", offset, err)
	}

	cache.Unlock("/a.bin")
	if !cache.TryLock("/a.bin") {
		t.Fatal("TryLock after Unlock should succeed")
	}

	// Re-registering the same path starts a new upload and clears the lock.
	cache.Register("/a.bin", 100, nil)
	if offset, err := cache.GetOffset("/a.bin"); err != nil || offset != 0 {
		t.Fatalf("offset after re-register = %d, %v; want 0, nil", offset, err)
	}
	if !cache.TryLock("/a.bin") {
		t.Fatal("TryLock after re-register should succeed (stale lock not cleared)")
	}

	// Completion removes all tracked state.
	cache.Complete("/a.bin")
	if _, err := cache.GetOffset("/a.bin"); err == nil {
		t.Fatal("GetOffset after Complete should report no active upload")
	}
}

// HEAD must never advertise an offset beyond the bytes on disk even if the
// cached offset was somehow pushed ahead of the file.
func TestTusHeadOffsetNeverExceedsFileSize(t *testing.T) {
	const chunkSize = 8 * 1024

	f := newTusTestFixture(t)
	payload := testPayload(chunkSize)
	uploadURL := f.create(t, "head-clamp.bin", chunkSize*2)

	res, _ := f.patch(t, uploadURL, 0, payload)
	io.Copy(io.Discard, res.Body)
	res.Body.Close()
	if res.StatusCode != http.StatusNoContent {
		t.Fatalf("PATCH: status %d, want 204", res.StatusCode)
	}

	// Push the cached offset beyond the real file size to prove HEAD clamps.
	realPath := filepath.Join(f.scope, "head-clamp.bin")
	f.cache.SetOffset(realPath, chunkSize*10)

	req, err := http.NewRequest(http.MethodHead, uploadURL, http.NoBody)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("X-Auth", f.token)

	headRes, err := f.client.Do(req)
	if err != nil {
		t.Fatalf("HEAD: %v", err)
	}
	defer headRes.Body.Close()

	if got := headRes.Header.Get("Upload-Offset"); got != strconv.Itoa(chunkSize) {
		t.Fatalf("HEAD Upload-Offset = %q, want clamped %d", got, chunkSize)
	}
}

// waitForPartialFile waits until the in-flight PATCH has streamed at least one
// byte through the handler, which can only happen while it holds the writer
// lock. It never takes the lock itself, so it cannot race the request for it.
func waitForPartialFile(t *testing.T, realPath string) {
	t.Helper()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if fi, err := os.Stat(realPath); err == nil && fi.Size() > 0 {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("timed out waiting for the in-flight PATCH to start writing")
}
