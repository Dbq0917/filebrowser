//go:build windows

package diskcache

import (
	"errors"

	"golang.org/x/sys/windows"
)

// isRenameRetryableError reports whether a failed rename may succeed on
// retry. On Windows renaming over a file that another process or reader
// still holds open fails with a sharing violation or access denied error.
func isRenameRetryableError(err error) bool {
	return errors.Is(err, windows.ERROR_SHARING_VIOLATION) ||
		errors.Is(err, windows.ERROR_ACCESS_DENIED)
}
