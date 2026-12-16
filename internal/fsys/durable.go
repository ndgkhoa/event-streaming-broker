package fsys

import (
	"errors"
	"io/fs"
	"path/filepath"
)

// MkdirDurable creates a directory that survives a power loss.
func MkdirDurable(filesystem FS, path string) error {
	path = filepath.Clean(path)
	unsynced := []string{path}
	for parent := filepath.Dir(path); parent != filepath.Dir(parent); parent = filepath.Dir(parent) {
		_, err := filesystem.ReadDir(parent)
		if err == nil {
			break
		}
		if !errors.Is(err, fs.ErrNotExist) {
			return err
		}
		unsynced = append(unsynced, parent)
	}
	if err := filesystem.MkdirAll(path); err != nil {
		return err
	}
	for _, dir := range unsynced {
		if err := filesystem.SyncDir(filepath.Dir(dir)); err != nil {
			return err
		}
	}
	return nil
}
