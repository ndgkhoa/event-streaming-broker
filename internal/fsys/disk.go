package fsys

import (
	"errors"
	"os"
)

const (
	filePerm = 0o600
	dirPerm  = 0o700
)

type Disk struct{}

type diskFile struct {
	*os.File
}

func (f diskFile) Size() (int64, error) {
	info, err := f.Stat()
	if err != nil {
		return 0, err
	}
	return info.Size(), nil
}

func (Disk) Create(path string) (File, error) {
	return open(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC)
}

func (Disk) Open(path string) (File, error) {
	return open(path, os.O_RDWR)
}

func open(path string, flag int) (File, error) {
	f, err := os.OpenFile(path, flag, filePerm)
	if err != nil {
		return nil, err
	}
	return diskFile{f}, nil
}

func (Disk) MkdirAll(path string) error { return os.MkdirAll(path, dirPerm) }

func (Disk) ReadDir(path string) ([]string, error) {
	entries, err := os.ReadDir(path)
	if err != nil {
		return nil, err
	}
	names := make([]string, len(entries))
	for i, entry := range entries {
		names[i] = entry.Name()
	}
	return names, nil
}

func (Disk) Remove(path string) error { return os.Remove(path) }

func (Disk) RemoveAll(path string) error { return os.RemoveAll(path) }

func (Disk) Rename(from, to string) error { return os.Rename(from, to) }

func (Disk) SyncDir(path string) error {
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	return errors.Join(dir.Sync(), dir.Close())
}
