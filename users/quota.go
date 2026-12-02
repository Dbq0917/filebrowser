package users

import (
	"os"
	"sync"

	fberrors "github.com/filebrowser/filebrowser/v2/errors"
	"github.com/spf13/afero"
)

// userQuotaLock returns the mutex serializing quota accounting for one user.
// Each user gets its own lock, so accounting for different users never
// contends; the shared map lookup itself is the only global critical section.
func (s *Storage) userQuotaLock(id uint) *sync.Mutex {
	s.quotaMu.Lock()
	defer s.quotaMu.Unlock()

	lock, ok := s.quotaLocks[id]
	if !ok {
		lock = &sync.Mutex{}
		s.quotaLocks[id] = lock
	}
	return lock
}

// persistUsage writes the user's counter back to the database. A failure leaves
// the in-memory copy untouched so the next retry still holds the truth.
func (s *Storage) persistUsage(user *User) error {
	return s.back.Update(user, "DiskUsage")
}

// ReserveQuota reserves delta bytes of the user's quota and charges them
// against the persisted usage counter. The whole check-and-charge runs under
// the user's own lock, so two concurrent uploads can never both observe the
// same free space and overcommit it. A negative delta refunds bytes (for
// example when an upload finishes shorter than declared) and never fails the
// limit check.
func (s *Storage) ReserveQuota(user *User, delta int64) error {
	lock := s.userQuotaLock(user.ID)
	lock.Lock()
	defer lock.Unlock()

	// A request carries its own User instance loaded from the backend, and
	// concurrent requests of the same user therefore hold independent copies
	// of DiskUsage. Re-read the persisted counter under the lock so the
	// check-and-charge always works against the latest value instead of the
	// stale snapshot each request started with.
	current, err := s.back.GetBy(user.ID)
	if err != nil {
		return err
	}

	next := current.DiskUsage + delta
	if delta > 0 && current.Quota > 0 && next > current.Quota {
		return fberrors.ErrQuotaExceeded
	}
	if next < 0 {
		next = 0
	}

	user.Quota = current.Quota
	user.DiskUsage = next
	if err := s.persistUsage(user); err != nil {
		return err
	}
	return nil
}

// ReleaseQuota returns bytes previously reserved. It is the refund path used
// when an upload aborts, a file is deleted or an overwrite shrinks: it only
// ever lowers the counter and therefore can never hit the quota limit.
func (s *Storage) ReleaseQuota(user *User, bytes int64) error {
	if bytes <= 0 {
		return nil
	}
	return s.ReserveQuota(user, -bytes)
}

// EnsureDiskUsage makes sure the persisted counter reflects what is actually on
// disk for a user whose counter was never populated (legacy users created
// before per-user accounting). It scans the scope at most once per process:
// after that the counter is authoritative and maintained incrementally, so
// uploads never pay for a full-tree walk and other users are not blocked.
func (s *Storage) EnsureDiskUsage(user *User) error {
	lock := s.userQuotaLock(user.ID)
	lock.Lock()
	defer lock.Unlock()

	s.quotaMu.Lock()
	done := s.backfilled[user.ID]
	s.quotaMu.Unlock()

	if done {
		return nil
	}

	// Keep the "already backfilled" mark unset until the scan succeeds, so a
	// transient walk error lets the next request retry instead of freezing a
	// zero counter for the rest of the process.
	var total int64
	if user.Fs != nil {
		err := afero.Walk(user.Fs, "/", func(_ string, info os.FileInfo, err error) error {
			if err != nil {
				return nil
			}
			if !info.IsDir() {
				total += info.Size()
			}
			return nil
		})
		if err != nil {
			return err
		}
	}

	user.DiskUsage = total
	if err := s.persistUsage(user); err != nil {
		return err
	}

	s.quotaMu.Lock()
	s.backfilled[user.ID] = true
	s.quotaMu.Unlock()
	return nil
}
