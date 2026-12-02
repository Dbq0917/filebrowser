package bolt

import (
	"errors"
	"path/filepath"
	"testing"

	"github.com/asdine/storm/v3"

	fberrors "github.com/filebrowser/filebrowser/v2/errors"
	"github.com/filebrowser/filebrowser/v2/users"
)

// The quota and usage counters live on the user document, so a process restart
// must reload them instead of resetting usage to zero (the bug where the first
// upload after a restart filled the disk).
func TestQuotaUsagePersistsAcrossReopen(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "db")

	db, err := storm.Open(dbPath)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	st, err := NewStorage(db)
	if err != nil {
		t.Fatalf("new storage: %v", err)
	}

	user := &users.User{Username: "persist", Password: "pw", Scope: "/users/persist", Quota: 100}
	if err := st.Users.Save(user); err != nil {
		t.Fatalf("save: %v", err)
	}
	if err := st.Users.ReserveQuota(user, 40); err != nil {
		t.Fatalf("reserve: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	// Reopen everything the way a restart would.
	db2, err := storm.Open(dbPath)
	if err != nil {
		t.Fatalf("reopen db: %v", err)
	}
	t.Cleanup(func() { _ = db2.Close() })
	st2, err := NewStorage(db2)
	if err != nil {
		t.Fatalf("new storage after reopen: %v", err)
	}

	reloaded, err := st2.Users.Get("", false, user.ID)
	if err != nil {
		t.Fatalf("reload user: %v", err)
	}
	if reloaded.Quota != 100 {
		t.Fatalf("quota after reopen = %d, want 100", reloaded.Quota)
	}
	if reloaded.DiskUsage != 40 {
		t.Fatalf("usage after reopen = %d, want 40 (counter reset on restart?)", reloaded.DiskUsage)
	}

	// The persisted counter is enforced immediately: only 60 bytes remain.
	over := &users.User{ID: user.ID}
	if err := st2.Users.ReserveQuota(over, 61); err == nil {
		t.Fatal("reservation past the persisted quota was allowed")
	} else if !errors.Is(err, fberrors.ErrQuotaExceeded) {
		t.Fatalf("unexpected error: %v", err)
	}
}
