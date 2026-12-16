package storage

import (
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"sort"
	"sync"

	"github.com/ndgkhoa/event-streaming-broker/internal/fsys"
)

const (
	defaultSegmentBytes = 64 << 20
	maxRetainedBuffer   = 4 << 20
)

var (
	ErrOutOfRange = errors.New("storage: offset out of range")
	ErrPoisoned   = errors.New("storage: log disabled after an earlier write failure")
	ErrClosed     = errors.New("storage: log closed")
)

type Options struct {
	SegmentBytes int64
	Logger       *slog.Logger
}

type Entry struct {
	Count     uint32
	Timestamp int64
	Payload   []byte
}

type Log struct {
	fs     fsys.FS
	dir    string
	opts   Options
	buffer []byte

	write sync.Mutex

	mu       sync.RWMutex
	segments []*segment
	start    uint64
	failure  error
	closed   bool
}

// Append writes entries and returns the offset of the first. They are not durable before Sync.
func (l *Log) Append(entries ...Entry) (uint64, error) {
	l.write.Lock()
	defer l.write.Unlock()
	if err := l.writable(); err != nil {
		return 0, err
	}
	active := l.active()
	base := active.next
	if len(entries) == 0 {
		return base, nil
	}

	frames := make([]Frame, len(entries))
	l.buffer = l.buffer[:0]
	next := base
	for i, entry := range entries {
		if entry.Count == 0 || len(entry.Payload) > MaxPayload {
			return 0, fmt.Errorf("storage: invalid entry: count %d, %d bytes", entry.Count, len(entry.Payload))
		}
		frames[i] = Frame{Base: next, Count: entry.Count, Timestamp: entry.Timestamp, Payload: entry.Payload}
		l.buffer = AppendFrame(l.buffer, frames[i])
		next = frames[i].Next()
	}

	if active.size > segmentHeaderSize && active.size+int64(len(l.buffer)) > l.opts.SegmentBytes {
		rolled, err := l.roll()
		if err != nil {
			return 0, l.poison(err)
		}
		active = rolled
	}
	position := active.size
	if _, err := active.file.WriteAt(l.buffer, position); err != nil {
		return 0, l.poison(err)
	}

	l.mu.Lock()
	for _, frame := range frames {
		active.observe(frame, position)
		position += int64(frame.Size())
	}
	active.size = position
	l.mu.Unlock()
	if cap(l.buffer) > maxRetainedBuffer {
		l.buffer = nil
	}
	return base, nil
}

func (l *Log) roll() (*segment, error) {
	active := l.active()
	if err := active.file.Sync(); err != nil {
		return nil, err
	}
	created, err := createSegment(l.fs, l.dir, active.next)
	if err != nil {
		return nil, err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.segments = append(l.segments, created)
	return created, nil
}

func (l *Log) Sync() error {
	if err := l.writable(); err != nil {
		return err
	}
	if err := l.active().file.Sync(); err != nil {
		// The kernel may have dropped the unwritten pages, so a retry could falsely succeed.
		return l.poison(err)
	}
	return nil
}

func (l *Log) Start() uint64 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.start
}

func (l *Log) Next() uint64 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.segments[len(l.segments)-1].next
}

func (l *Log) Bytes() int64 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	var total int64
	for _, s := range l.segments {
		total += s.size
	}
	return total
}

func (l *Log) Err() error {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.failure
}

func (l *Log) Close() error {
	l.write.Lock()
	defer l.write.Unlock()
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return nil
	}
	l.closed = true
	var errs []error
	if l.failure == nil {
		errs = append(errs, l.segments[len(l.segments)-1].file.Sync())
	}
	for _, s := range l.segments {
		errs = append(errs, s.file.Close())
	}
	return errors.Join(errs...)
}

func (l *Log) active() *segment {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.segments[len(l.segments)-1]
}

func (l *Log) writable() error {
	l.mu.RLock()
	defer l.mu.RUnlock()
	if l.closed {
		return ErrClosed
	}
	if l.failure != nil {
		return fmt.Errorf("%w: %w", ErrPoisoned, l.failure)
	}
	return nil
}

func (l *Log) poison(err error) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.failure == nil {
		l.failure = err
		l.opts.Logger.Error("log disabled after write failure", "dir", l.dir, "error", err)
	}
	return err
}

func (l *Log) segmentAt(offset uint64) int {
	return sort.Search(len(l.segments), func(i int) bool { return l.segments[i].base > offset }) - 1
}

func (l *Log) load(i int) error {
	s := l.segments[i]
	if s.loaded {
		return nil
	}
	if _, err := s.scan(); err != nil {
		return fmt.Errorf("load segment %s: %w", s.path, err)
	}
	if expected := l.segments[i+1].base; s.next != expected {
		return fmt.Errorf("%w: segment %s ends at %d, expected %d", ErrCorrupt, s.path, s.next, expected)
	}
	return nil
}

func readError(err error) error {
	if errors.Is(err, fs.ErrClosed) {
		return ErrOutOfRange
	}
	return err
}
