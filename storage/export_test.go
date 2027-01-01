package storage

import "os"

// SetSyncFile replaces what writes a file or a directory to the disk, until
// restore is called.
func SetSyncFile(f func(*os.File) error) (restore func()) {
	syncFile = f
	return func() { syncFile = (*os.File).Sync }
}
