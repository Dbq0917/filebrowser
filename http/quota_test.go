package fbhttp

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/filebrowser/filebrowser/v2/diskcache"
	"github.com/filebrowser/filebrowser/v2/settings"
	"github.com/filebrowser/filebrowser/v2/storage"
	"github.com/filebrowser/filebrowser/v2/users"
)

// loadUser fetches the test user through the store the way a request does, so
// the asserted DiskUsage is the one persisted in the database.
func loadQuotaUser(t *testing.T, st *storage.Storage, id uint) *users.User {
	t.Helper()
	u, err := st.Users.Get("", false, id)
	if err != nil {
		t.Fatalf("load user: %v", err)
	}
	return u
}

// An upload larger than the remaining quota is rejected before writing, with
// 507 Insufficient Storage, and nothing lands on disk or stays charged.
func TestResourcePostRejectsOverQuotaWith507(t *testing.T) {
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
	u.Quota = 10
	if err := st.Users.Update(u, "Quota"); err != nil {
		t.Fatal(err)
	}
	signed := signToken(t, perm, key)

	req, _ := http.NewRequest(http.MethodPost, "/big.bin", strings.NewReader("this is way more than ten bytes"))
	req.Header.Set("X-Auth", signed)
	rec := httptest.NewRecorder()
	handle(resourcePostHandler(diskcache.NewNoOp()), "", st, &settings.Server{}).ServeHTTP(rec, req)

	if rec.Code != http.StatusInsufficientStorage {
		t.Fatalf("status = %d, want 507; body=%q", rec.Code, rec.Body.String())
	}
	if _, statErr := os.Stat(filepath.Join(userScope, "big.bin")); !os.IsNotExist(statErr) {
		t.Fatalf("rejected upload left a file on disk: %v", statErr)
	}
	if got := loadQuotaUser(t, st, 1).DiskUsage; got != 0 {
		t.Fatalf("usage after rejected upload = %d, want 0", got)
	}
}

// Two uploads that together exceed the quota run concurrently. The per-user
// lock admits one and rejects the other: the disk never holds more than the
// quota and usage never goes negative or overshoots.
func TestResourcePostConcurrentUploadsAdmitOnlyOne(t *testing.T) {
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
	// Each upload is 12 bytes; the quota fits exactly one.
	u.Quota = 12
	if err := st.Users.Update(u, "Quota"); err != nil {
		t.Fatal(err)
	}
	token := signToken(t, perm, key)
	handler := handle(resourcePostHandler(diskcache.NewNoOp()), "", st, &settings.Server{})

	const n = 4
	var wg, ready sync.WaitGroup
	ready.Add(n)
	wg.Add(n)
	statuses := make(chan int, n)

	for i := 0; i < n; i++ {
		i := i
		go func() {
			defer wg.Done()
			ready.Done()
			ready.Wait()

			req, _ := http.NewRequest(http.MethodPost, "/file-"+strconv.Itoa(i)+".bin", strings.NewReader("twelve bytes"))
			req.Header.Set("X-Auth", token)
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)
			statuses <- rec.Code
		}()
	}
	wg.Wait()
	close(statuses)

	allowed, rejected := 0, 0
	for status := range statuses {
		switch status {
		case http.StatusOK:
			allowed++
		case http.StatusInsufficientStorage:
			rejected++
		default:
			t.Fatalf("unexpected status %d", status)
		}
	}
	if allowed != 1 || rejected != n-1 {
		t.Fatalf("allowed=%d rejected=%d, want exactly 1 allowed and %d rejected", allowed, rejected, n-1)
	}
	if got := loadQuotaUser(t, st, 1).DiskUsage; got != 12 {
		t.Fatalf("usage = %d, want 12 (oversold?)", got)
	}
}

// Replacing a same-name file with a smaller version refunds the difference and
// a subsequent delete returns the rest, so usage only ever tracks real bytes.
func TestResourcePostOverwriteRefundsSizeDifference(t *testing.T) {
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
	u.Quota = 100
	if err := st.Users.Update(u, "Quota"); err != nil {
		t.Fatal(err)
	}
	token := signToken(t, perm, key)
	server := &settings.Server{}

	post := func(name, body string, override bool) int {
		url := "/" + name
		if override {
			url += "?override=true"
		}
		req, _ := http.NewRequest(http.MethodPost, url, strings.NewReader(body))
		req.Header.Set("X-Auth", token)
		rec := httptest.NewRecorder()
		handle(resourcePostHandler(diskcache.NewNoOp()), "", st, server).ServeHTTP(rec, req)
		return rec.Code
	}

	if status := post("same.bin", "twelve bytes", false); status != http.StatusOK {
		t.Fatalf("initial upload status = %d", status)
	}
	if got := loadQuotaUser(t, st, 1).DiskUsage; got != 12 {
		t.Fatalf("usage after 12-byte upload = %d, want 12", got)
	}

	// Same name, 4-byte replacement: usage must drop to 4, not stay at 12.
	if status := post("same.bin", "four", true); status != http.StatusOK {
		t.Fatalf("overwrite status = %d", status)
	}
	if got := loadQuotaUser(t, st, 1).DiskUsage; got != 4 {
		t.Fatalf("usage after smaller overwrite = %d, want 4 (quota not refunded?)", got)
	}

	// Deleting the file returns the remaining 4 bytes.
	delReq, _ := http.NewRequest(http.MethodDelete, "/same.bin", http.NoBody)
	delReq.Header.Set("X-Auth", token)
	delRec := httptest.NewRecorder()
	handle(resourceDeleteHandler(diskcache.NewNoOp()), "", st, server).ServeHTTP(delRec, delReq)
	if delRec.Code != http.StatusNoContent {
		t.Fatalf("delete status = %d body=%q", delRec.Code, delRec.Body.String())
	}
	if got := loadQuotaUser(t, st, 1).DiskUsage; got != 0 {
		t.Fatalf("usage after delete = %d, want 0", got)
	}
}

// A legacy user whose counter starts at zero gets backfilled from a scope scan
// on the first upload, so pre-existing files count against the quota instead of
// being forgotten after a restart.
func TestResourcePostBackfillsLegacyUsageBeforeReserve(t *testing.T) {
	root := t.TempDir()
	userScope := filepath.Join(root, "user")
	if err := os.MkdirAll(userScope, 0o755); err != nil {
		t.Fatal(err)
	}
	// 8 bytes already on disk for a user that predates usage accounting.
	if err := os.WriteFile(filepath.Join(userScope, "legacy.bin"), []byte("legacy!!"), 0o640); err != nil {
		t.Fatal(err)
	}

	key := []byte("test-signing-key")
	perm := users.Permissions{Create: true, Modify: true}
	st := scopedUserStorage(t, userScope, perm, key)
	u, err := st.Users.Get("", false, uint(1))
	if err != nil {
		t.Fatal(err)
	}
	u.Quota = 10
	if err := st.Users.Update(u, "Quota"); err != nil {
		t.Fatal(err)
	}
	token := signToken(t, perm, key)

	// 5 more bytes would fit a zero counter (0 + 5 <= 10) but not the
	// backfilled one (8 + 5 > 10).
	req, _ := http.NewRequest(http.MethodPost, "/new.bin", strings.NewReader("five!"))
	req.Header.Set("X-Auth", token)
	rec := httptest.NewRecorder()
	handle(resourcePostHandler(diskcache.NewNoOp()), "", st, &settings.Server{}).ServeHTTP(rec, req)

	if rec.Code != http.StatusInsufficientStorage {
		t.Fatalf("status = %d, want 507 after backfill; body=%q", rec.Code, rec.Body.String())
	}
}
