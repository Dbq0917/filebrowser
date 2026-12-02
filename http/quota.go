package fbhttp

import (
	"os"

	"github.com/spf13/afero"
)

// dirSize sums the size of every regular file under path. Directories
// themselves are not charged, matching the usage counter maintained during
// uploads, which only counts file bytes.
func dirSize(afs afero.Fs, path string) (int64, error) {
	var total int64
	err := afero.Walk(afs, path, func(_ string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if !info.IsDir() {
			total += info.Size()
		}
		return nil
	})
	return total, err
}

// entrySize returns the charged size of a file or directory at path.
func entrySize(afs afero.Fs, path string) (int64, error) {
	info, err := afs.Stat(path)
	if err != nil {
		return 0, err
	}
	if info.IsDir() {
		return dirSize(afs, path)
	}
	return info.Size(), nil
}

// reserveQuota charges delta bytes for the request's user. A zero quota means
// the user has no limit and accounting still runs, so usage stays accurate for
// the moment an administrator sets a quota later.
func reserveQuota(d *data, delta int64) error {
	return d.store.Users.ReserveQuota(d.user, delta)
}

// releaseQuota refunds bytes previously reserved for the request's user.
func releaseQuota(d *data, bytes int64) error {
	return d.store.Users.ReleaseQuota(d.user, bytes)
}

// ensureDiskUsage backfills the usage of legacy users on first use. It is
// called once per upload request, but only the first call per process and user
// actually scans the scope.
func ensureDiskUsage(d *data) error {
	return d.store.Users.EnsureDiskUsage(d.user)
}
