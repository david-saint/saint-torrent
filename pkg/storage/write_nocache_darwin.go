//go:build darwin

package storage

import (
	"os"

	"golang.org/x/sys/unix"
)

const writeNoCacheSupported = true

// enableWriteNoCache enables F_NOCACHE on f so large piece writes stream
// straight to the device instead of piling up in the macOS page cache and
// triggering long fsync/F_FULLFSYNC stalls on slow external volumes.
//
// Filesystems that refuse F_NOCACHE return an error; callers treat a false
// return as a graceful fallback to normal buffered writes and the flush helper.
func enableWriteNoCache(f *os.File) bool {
	conn, err := f.SyscallConn()
	if err != nil {
		return false
	}
	var fcntlErr error
	if err := conn.Control(func(fd uintptr) {
		_, fcntlErr = unix.FcntlInt(fd, unix.F_NOCACHE, 1)
	}); err != nil {
		return false
	}
	return fcntlErr == nil
}
