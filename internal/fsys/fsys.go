package fsys

import "io"

type File interface {
	io.ReaderAt
	io.WriterAt
	io.Closer
	Size() (int64, error)
	Sync() error
	Truncate(size int64) error
}

type FS interface {
	Create(path string) (File, error)
	Open(path string) (File, error)
	MkdirAll(path string) error
	ReadDir(path string) ([]string, error)
	Remove(path string) error
	RemoveAll(path string) error
	Rename(from, to string) error
	SyncDir(path string) error
}
