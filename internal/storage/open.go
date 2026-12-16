package storage

import (
	"errors"
	"fmt"
	"log/slog"
	"slices"

	"github.com/ndgkhoa/event-streaming-broker/internal/fsys"
)

// Open recovers the log in dir, cutting a torn tail, or creates it.
func Open(fs fsys.FS, dir string, opts Options) (*Log, error) {
	if opts.SegmentBytes <= 0 {
		opts.SegmentBytes = defaultSegmentBytes
	}
	if opts.Logger == nil {
		opts.Logger = slog.New(slog.DiscardHandler)
	}
	if err := fsys.MkdirDurable(fs, dir); err != nil {
		return nil, err
	}
	l := &Log{fs: fs, dir: dir, opts: opts}
	if err := l.recover(); err != nil {
		for _, s := range l.segments {
			err = errors.Join(err, s.file.Close())
		}
		return nil, fmt.Errorf("open log %s: %w", dir, err)
	}
	l.start = l.segments[0].base
	return l, nil
}

func (l *Log) recover() error {
	if err := l.openSegments(); err != nil {
		return err
	}
	if err := l.dropUnfinishedRoll(); err != nil {
		return err
	}
	if len(l.segments) == 0 {
		first, err := createSegment(l.fs, l.dir, 0)
		if err != nil {
			return err
		}
		l.segments = append(l.segments, first)
		return nil
	}
	if err := l.linkSegments(); err != nil {
		return err
	}
	return l.cutTornTail()
}

func (l *Log) openSegments() error {
	names, err := l.fs.ReadDir(l.dir)
	if err != nil {
		return err
	}
	var bases []uint64
	for _, name := range names {
		if base, ok := parseSegmentName(name); ok {
			bases = append(bases, base)
		}
	}
	slices.Sort(bases)
	for _, base := range bases {
		s, err := openSegment(l.fs, l.dir, base)
		if err != nil {
			return err
		}
		l.segments = append(l.segments, s)
	}
	return nil
}

func (l *Log) linkSegments() error {
	for i, s := range l.segments {
		if valid, err := s.hasValidHeader(); err != nil || !valid {
			return errors.Join(err, fmt.Errorf("%w: bad header in %s", ErrCorrupt, s.path))
		}
		if i+1 < len(l.segments) {
			s.next = l.segments[i+1].base
		}
	}
	return nil
}

func (l *Log) dropUnfinishedRoll() error {
	if len(l.segments) == 0 {
		return nil
	}
	last := l.segments[len(l.segments)-1]
	valid, err := last.hasValidHeader()
	if err != nil || valid || last.size > segmentHeaderSize {
		return err
	}
	l.segments = l.segments[:len(l.segments)-1]
	return l.deleteSegment(last)
}

func (l *Log) cutTornTail() error {
	active := l.segments[len(l.segments)-1]
	valid, err := active.scan()
	if err != nil {
		l.opts.Logger.Warn("discarding unreadable log tail",
			"segment", active.path, "offset", active.next, "bytes", active.size-valid, "reason", err)
		if err := active.file.Truncate(valid); err != nil {
			return err
		}
		active.size = valid
		active.loaded = true
	}
	return errors.Join(active.file.Sync(), l.fs.SyncDir(l.dir))
}

func (l *Log) deleteSegment(s *segment) error {
	return errors.Join(s.file.Close(), l.fs.Remove(s.path), l.fs.SyncDir(l.dir))
}
