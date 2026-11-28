//go:build !windows

package diskcache

// isRenameRetryableError reports whether a failed rename may succeed on
// retry. POSIX rename(2) atomically replaces the destination even when it
// is open by a reader, so failures are permanent.
func isRenameRetryableError(_ error) bool {
	return false
}
