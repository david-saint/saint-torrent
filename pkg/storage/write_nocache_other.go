//go:build !darwin

package storage

import "os"

const writeNoCacheSupported = false

func enableWriteNoCache(*os.File) bool {
	return false
}
