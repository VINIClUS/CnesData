//go:build !windows

package platform

import (
	"errors"
	"os"
	"path/filepath"
)

// RenameDurable renames from to to and fsyncs the destination directory.
func RenameDurable(from, to string) error {
	if err := os.Rename(from, to); err != nil {
		return err
	}
	return SyncDir(filepath.Dir(to))
}

// SyncDir fsyncs dir so that its entries survive a power loss.
func SyncDir(dir string) error {
	handle, err := os.Open(dir)
	if err != nil {
		return err
	}
	return errors.Join(handle.Sync(), handle.Close())
}
