package crashfs

import (
	"errors"
	"io/fs"
	"maps"
	"math/rand/v2"
	"path/filepath"
	"slices"
	"strings"
	"sync"

	"github.com/ndgkhoa/event-streaming-broker/internal/fsys"
)

const sectorSize = 512

var ErrInjected = errors.New("crashfs: injected failure")

type node struct {
	dir    bool
	live   []byte
	synced []byte
}

type FS struct {
	mu        sync.Mutex
	live      map[string]*node
	durable   map[string]*node
	failSync  bool
	failWrite bool
}

func New() *FS {
	return &FS{live: map[string]*node{}, durable: map[string]*node{}}
}

func (f *FS) FailSync(fail bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failSync = fail
}

// FailWrite makes every write stop halfway while fail is true.
func (f *FS) FailWrite(fail bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failWrite = fail
}

// Crash returns the disk as it could look after a power loss.
func (f *FS) Crash(rng *rand.Rand) *FS {
	f.mu.Lock()
	defer f.mu.Unlock()
	next := New()
	paths := slices.Sorted(maps.Keys(f.live))
	for path := range f.durable {
		if _, ok := f.live[path]; !ok {
			paths = append(paths, path)
		}
	}
	slices.Sort(paths)
	for _, path := range paths {
		survivor := f.durable[path]
		if f.live[path] != survivor && rng.IntN(2) == 0 {
			survivor = f.live[path]
		}
		if survivor == nil || !next.hasParent(path) {
			continue
		}
		data := survivor.afterCrash(rng)
		restored := &node{dir: survivor.dir, live: data, synced: slices.Clone(data)}
		next.live[path] = restored
		next.durable[path] = restored
	}
	return next
}

func (f *FS) hasParent(path string) bool {
	parent := filepath.Dir(path)
	if parent == "/" || parent == "." {
		return true
	}
	n, ok := f.live[parent]
	return ok && n.dir
}

func (n *node) afterCrash(rng *rand.Rand) []byte {
	low, high := min(len(n.live), len(n.synced)), max(len(n.live), len(n.synced))
	data := make([]byte, low+rng.IntN(high-low+1))
	for start := 0; start < len(data); start += sectorSize {
		end := min(start+sectorSize, len(data))
		source := n.synced
		if rng.IntN(2) == 0 {
			source = n.live
		}
		if start < len(source) {
			copy(data[start:end], source[start:])
		}
	}
	return data
}

func (f *FS) Create(path string) (fsys.File, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.hasParent(path) {
		return nil, &fs.PathError{Op: "create", Path: path, Err: fs.ErrNotExist}
	}
	n := f.live[path]
	if n == nil {
		n = &node{}
		f.live[path] = n
	}
	n.live = nil
	return &file{fs: f, node: n}, nil
}

func (f *FS) Open(path string) (fsys.File, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	n, ok := f.live[path]
	if !ok || n.dir {
		return nil, &fs.PathError{Op: "open", Path: path, Err: fs.ErrNotExist}
	}
	return &file{fs: f, node: n}, nil
}

func (f *FS) MkdirAll(path string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	for current := filepath.Clean(path); current != "/" && current != "."; current = filepath.Dir(current) {
		if f.live[current] == nil {
			f.live[current] = &node{dir: true}
		}
	}
	return nil
}

func (f *FS) ReadDir(path string) ([]string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if n := f.live[path]; n == nil || !n.dir {
		return nil, &fs.PathError{Op: "readdir", Path: path, Err: fs.ErrNotExist}
	}
	var names []string
	for entry := range f.live {
		if filepath.Dir(entry) == path {
			names = append(names, filepath.Base(entry))
		}
	}
	slices.Sort(names)
	return names, nil
}

func (f *FS) Remove(path string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.live[path] == nil {
		return &fs.PathError{Op: "remove", Path: path, Err: fs.ErrNotExist}
	}
	delete(f.live, path)
	return nil
}

func (f *FS) RemoveAll(path string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	maps.DeleteFunc(f.live, func(entry string, _ *node) bool {
		return entry == path || strings.HasPrefix(entry, path+"/")
	})
	return nil
}

func (f *FS) Rename(from, to string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := f.live[from]
	if n == nil {
		return &fs.PathError{Op: "rename", Path: from, Err: fs.ErrNotExist}
	}
	delete(f.live, from)
	f.live[to] = n
	return nil
}

func (f *FS) SyncDir(path string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failSync {
		return ErrInjected
	}
	inDir := func(entry string, _ *node) bool { return filepath.Dir(entry) == path }
	maps.DeleteFunc(f.durable, inDir)
	for entry, n := range f.live {
		if inDir(entry, n) {
			f.durable[entry] = n
		}
	}
	return nil
}
