//go:build windows

package platform

import (
	"os"

	"golang.org/x/sys/windows"
)

// RenameDurable replaces to with from and returns only after the move reaches the disk.
func RenameDurable(from, to string) error {
	source, err := windows.UTF16PtrFromString(from)
	if err != nil {
		return err
	}
	target, err := windows.UTF16PtrFromString(to)
	if err != nil {
		return err
	}
	const flags = windows.MOVEFILE_REPLACE_EXISTING | windows.MOVEFILE_WRITE_THROUGH
	if err := windows.MoveFileEx(source, target, flags); err != nil {
		return &os.LinkError{Op: "rename", Old: from, New: to, Err: err}
	}
	return nil
}

// SyncDir is a no-op because Windows cannot flush a directory handle opened for reading.
func SyncDir(string) error { return nil }
