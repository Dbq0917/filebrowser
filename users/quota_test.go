package users

import (
	"errors"
	"path/filepath"
	"sync"
	"testing"

	fberrors "github.com/filebrowser/filebrowser/v2/errors"
	"github.com/spf13/afero"
)

// quotaBackend is an in-memory StorageBackend that actually persists field
// updates, so the accounting tests observe the same counter the production
// bolt backend would store.
type quotaBackend struct {
	mu    sync.Mutex
	users map[uint]*User
}

func newQuotaBackend() *quotaBackend {
	return &quotaBackend{users: map[uint]*User{}}
}

func (b *quotaBackend) GetBy(id interface{}) (*User, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	switch id := id.(type) {
	case uint:
		if u, ok := b.users[id]; ok {
			cp := *u
			return &cp, nil
		}
	case string:
		for _, u := range b.users {
			if u.Username == id {
				cp := *u
				return &cp, nil
			}
		}
	}
	return nil, fberrors.ErrNotExist
}

func (b *quotaBackend) GetByScope(scope string) (*User, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, u := range b.users {
		if u.Scope == scope {
			cp := *u
			return &cp, nil
		}
	}
	return nil, fberrors.ErrNotExist
}

func (b *quotaBackend) Gets() ([]*User, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := make([]*User, 0, len(b.users))
	for _, u := range b.users {
		cp := *u
		out = append(out, &cp)
	}
	return out, nil
}

func (b *quotaBackend) Save(u *User) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if u.ID == 0 {
		u.ID = uint(len(b.users) + 1)
	}
	cp := *u
	b.users[u.ID] = &cp
	return nil
}

func (b *quotaBackend) Update(u *User, fields ...string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	stored, ok := b.users[u.ID]
	if !ok {
		return fberrors.ErrNotExist
	}
	if len(fields) == 0 {
		cp := *u
		b.users[u.ID] = &cp
		return nil
	}
	for _, field := range fields {
		switch field {
		case "DiskUsage":
			stored.DiskUsage = u.DiskUsage
		case "Quota":
			stored.Quota = u.Quota
		}
	}
	return nil
}

func (b *quotaBackend) DeleteByID(id uint) error      { delete(b.users, id); return nil }
func (b *quotaBackend) DeleteByUsername(string) error { return nil }
func (b *quotaBackend) CountAdmins() (int, error)     { return 0, nil }

// quotaUser builds a saved user with a filesystem rooted at a temp directory.
func quotaUser(t *testing.T, store *Storage, quota int64) *User {
	t.Helper()
	scope := t.TempDir()
	user := &User{
		Username: "quota-user",
		Password: "pw",
		Scope:    scope,
		Quota:    quota,
		Fs:       afero.NewBasePathFs(afero.NewOsFs(), scope),
	}
	if err := store.Save(user); err != nil {
		t.Fatalf("save user: %v", err)
	}
	return user
}

// The usage accounting group. Two concurrent uploads that each need the whole
// remaining quota must not both be admitted: the per-user lock makes the
// check-and-charge atomic, so exactly one reservation succeeds and the other
// is rejected instead of overcommitting the disk.
func TestQuotaConcurrentReservationsAdmitOnlyOne(t *testing.T) {
	store := NewStorage(newQuotaBackend())
	// One slot of 10 bytes remains; each upload asks for the full 10.
	user := quotaUser(t, store, 10)

	const goroutines = 8
	var wg, ready sync.WaitGroup
	ready.Add(goroutines)
	wg.Add(goroutines)
	allowed := make(chan error, goroutines)

	for i := 0; i < goroutines; i++ {
		go func() {
			defer wg.Done()
			ready.Done()
			ready.Wait()
			allowed <- store.ReserveQuota(user, 10)
		}()
	}
	wg.Wait()
	close(allowed)

	granted, rejected := 0, 0
	for err := range allowed {
		switch {
		case err == nil:
			granted++
		case errors.Is(err, fberrors.ErrQuotaExceeded):
			rejected++
		default:
			t.Fatalf("unexpected reservation error: %v", err)
		}
	}

	if granted != 1 {
		t.Fatalf("granted %d reservations, want exactly 1", granted)
	}
	if rejected != goroutines-1 {
		t.Fatalf("rejected %d reservations, want %d", rejected, goroutines-1)
	}
	if user.DiskUsage != 10 {
		t.Fatalf("usage after concurrent reservations = %d, want 10 (oversold?)", user.DiskUsage)
	}

	// The persisted counter must match the in-memory one: a restart has to
	// remember the charge rather than resetting usage to zero.
	stored, err := store.back.GetBy(user.ID)
	if err != nil {
		t.Fatalf("reload user: %v", err)
	}
	if stored.DiskUsage != 10 {
		t.Fatalf("persisted usage = %d, want 10", stored.DiskUsage)
	}
}

// Replacing a same-name file with a smaller version must only charge the size
// difference and refund the freed bytes: replacing a 12-byte file with a
// 4-byte one lowers usage by 8, never leaving the old size counted.
func TestQuotaOverwriteChargesSizeDifference(t *testing.T) {
	store := NewStorage(newQuotaBackend())
	user := quotaUser(t, store, 100)

	// Initial upload of a 12-byte file.
	if err := store.ReserveQuota(user, 12); err != nil {
		t.Fatalf("initial reservation: %v", err)
	}
	if user.DiskUsage != 12 {
		t.Fatalf("usage after upload = %d, want 12", user.DiskUsage)
	}

	// Same-name overwrite with a 4-byte version: the handler refunds the old
	// 12 bytes then reserves the new 4, which is equivalent to reserving the
	// difference (4 - 12 = -8).
	if err := store.ReleaseQuota(user, 12); err != nil {
		t.Fatalf("refund old file: %v", err)
	}
	if err := store.ReserveQuota(user, 4); err != nil {
		t.Fatalf("reserve new file: %v", err)
	}

	if user.DiskUsage != 4 {
		t.Fatalf("usage after overwrite = %d, want 4 (difference not applied?)", user.DiskUsage)
	}

	// Growing the same name only charges the added bytes: 4 -> 9 adds 5.
	if err := store.ReleaseQuota(user, 4); err != nil {
		t.Fatalf("refund before grow: %v", err)
	}
	if err := store.ReserveQuota(user, 9); err != nil {
		t.Fatalf("reserve grown file: %v", err)
	}
	if user.DiskUsage != 9 {
		t.Fatalf("usage after grow = %d, want 9", user.DiskUsage)
	}

	// A delete gives the remaining bytes back and usage returns to zero.
	if err := store.ReleaseQuota(user, 9); err != nil {
		t.Fatalf("release on delete: %v", err)
	}
	if user.DiskUsage != 0 {
		t.Fatalf("usage after delete = %d, want 0", user.DiskUsage)
	}
}

// Legacy users (a zero counter created before accounting existed) get their
// real usage backfilled by a single scope scan on first use, and the scan runs
// only once so later uploads never pay for a full-tree recount.
func TestQuotaBackfillsLegacyUsageOnce(t *testing.T) {
	store := NewStorage(newQuotaBackend())
	user := quotaUser(t, store, 100)

	// Pre-existing files on disk, created out of band as a legacy user would
	// have them.
	if err := afero.WriteFile(user.Fs, "/big.bin", make([]byte, 30), 0o640); err != nil {
		t.Fatal(err)
	}
	nested := filepath.Join("/", "dir")
	if err := user.Fs.MkdirAll(nested, 0o750); err != nil {
		t.Fatal(err)
	}
	if err := afero.WriteFile(user.Fs, filepath.Join(nested, "small.bin"), make([]byte, 7), 0o640); err != nil {
		t.Fatal(err)
	}

	if err := store.EnsureDiskUsage(user); err != nil {
		t.Fatalf("backfill: %v", err)
	}
	if user.DiskUsage != 37 {
		t.Fatalf("backfilled usage = %d, want 37", user.DiskUsage)
	}

	// A second call is a no-op: even after the on-disk content changes, the
	// counter is maintained incrementally rather than recounted.
	if err := afero.WriteFile(user.Fs, "/extra.bin", make([]byte, 5), 0o640); err != nil {
		t.Fatal(err)
	}
	if err := store.EnsureDiskUsage(user); err != nil {
		t.Fatalf("second backfill: %v", err)
	}
	if user.DiskUsage != 37 {
		t.Fatalf("usage re-scanned = %d, want cached 37", user.DiskUsage)
	}

	// The backfilled value is persisted for the next process.
	stored, err := store.back.GetBy(user.ID)
	if err != nil {
		t.Fatalf("reload: %v", err)
	}
	if stored.DiskUsage != 37 {
		t.Fatalf("persisted usage = %d, want 37", stored.DiskUsage)
	}
}

// Refunds must never drive the counter below zero.
func TestQuotaReleaseClampsAtZero(t *testing.T) {
	store := NewStorage(newQuotaBackend())
	user := quotaUser(t, store, 100)

	if err := store.ReserveQuota(user, 5); err != nil {
		t.Fatalf("reserve: %v", err)
	}
	if err := store.ReleaseQuota(user, 50); err != nil {
		t.Fatalf("over-release: %v", err)
	}
	if user.DiskUsage != 0 {
		t.Fatalf("usage = %d, want clamp at 0", user.DiskUsage)
	}
}

// A zero quota means unlimited: large reservations are still tracked.
func TestQuotaZeroMeansUnlimited(t *testing.T) {
	store := NewStorage(newQuotaBackend())
	user := quotaUser(t, store, 0)

	if err := store.ReserveQuota(user, 1<<30); err != nil {
		t.Fatalf("unlimited reservation rejected: %v", err)
	}
	if user.DiskUsage != 1<<30 {
		t.Fatalf("usage = %d, want %d", user.DiskUsage, int64(1<<30))
	}
}
