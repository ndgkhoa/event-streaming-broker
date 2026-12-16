package crashfs

import (
	"io"
	"io/fs"
	"slices"
)

type file struct {
	fs     *FS
	node   *node
	closed bool
}

func (f *file) ReadAt(p []byte, off int64) (int, error) {
	f.fs.mu.Lock()
	defer f.fs.mu.Unlock()
	if f.closed {
		return 0, fs.ErrClosed
	}
	if off >= int64(len(f.node.live)) {
		return 0, io.EOF
	}
	n := copy(p, f.node.live[off:])
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

func (f *file) WriteAt(p []byte, off int64) (int, error) {
	f.fs.mu.Lock()
	defer f.fs.mu.Unlock()
	if f.closed {
		return 0, fs.ErrClosed
	}
	if f.fs.failWrite {
		p = p[:len(p)/2]
	}
	if end := int(off) + len(p); end > len(f.node.live) {
		f.node.live = append(f.node.live, make([]byte, end-len(f.node.live))...)
	}
	n := copy(f.node.live[off:], p)
	if f.fs.failWrite {
		return n, ErrInjected
	}
	return n, nil
}

func (f *file) Size() (int64, error) {
	f.fs.mu.Lock()
	defer f.fs.mu.Unlock()
	return int64(len(f.node.live)), nil
}

func (f *file) Sync() error {
	f.fs.mu.Lock()
	defer f.fs.mu.Unlock()
	if f.closed {
		return fs.ErrClosed
	}
	if f.fs.failSync {
		return ErrInjected
	}
	f.node.synced = slices.Clone(f.node.live)
	return nil
}

func (f *file) Truncate(size int64) error {
	f.fs.mu.Lock()
	defer f.fs.mu.Unlock()
	if f.closed {
		return fs.ErrClosed
	}
	resized := make([]byte, size)
	copy(resized, f.node.live)
	f.node.live = resized
	return nil
}

func (f *file) Close() error {
	f.fs.mu.Lock()
	defer f.fs.mu.Unlock()
	if f.closed {
		return fs.ErrClosed
	}
	f.closed = true
	return nil
}
