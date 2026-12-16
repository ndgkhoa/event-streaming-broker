package storage

import (
	"fmt"
	"slices"
	"time"
)

type Retention struct {
	MaxBytes int64
	MaxAge   time.Duration
}

func (l *Log) TruncateSuffix(offset uint64) error {
	l.write.Lock()
	defer l.write.Unlock()
	if err := l.writable(); err != nil {
		return err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	next := l.segments[len(l.segments)-1].next
	if offset == next {
		return nil
	}
	if offset < l.start || offset > next {
		return fmt.Errorf("%w: truncate to %d, log is [%d, %d]", ErrOutOfRange, offset, l.start, next)
	}
	if err := l.truncateSuffix(offset); err != nil {
		l.failure = err
		return err
	}
	return nil
}

func (l *Log) truncateSuffix(offset uint64) error {
	i := l.segmentAt(offset)
	if err := l.load(i); err != nil {
		return err
	}
	target := l.segments[i]
	position, err := target.locate(offset, target.size)
	if err != nil {
		return err
	}
	for last := len(l.segments) - 1; last > i; last-- {
		if err := l.deleteSegment(l.segments[last]); err != nil {
			return err
		}
		l.segments = l.segments[:last]
	}
	if err := target.file.Truncate(position); err != nil {
		return err
	}
	if err := target.file.Sync(); err != nil {
		return err
	}
	target.size = position
	_, err = target.scan()
	return err
}

func (l *Log) TruncatePrefix(offset uint64) error {
	l.write.Lock()
	defer l.write.Unlock()
	if err := l.writable(); err != nil {
		return err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if next := l.segments[len(l.segments)-1].next; offset > next {
		return fmt.Errorf("%w: truncate prefix to %d, log ends at %d", ErrOutOfRange, offset, next)
	}
	for len(l.segments) > 1 && l.segments[1].base <= offset {
		if err := l.dropOldest(); err != nil {
			return err
		}
	}
	l.start = max(l.start, offset)
	return nil
}

func (l *Log) dropOldest() error {
	oldest := l.segments[0]
	l.segments = l.segments[1:]
	l.start = max(l.start, l.segments[0].base)
	if err := l.deleteSegment(oldest); err != nil {
		l.failure = err
		return err
	}
	return nil
}

func (l *Log) Reset(offset uint64) error {
	l.write.Lock()
	defer l.write.Unlock()
	if err := l.writable(); err != nil {
		return err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if err := l.reset(offset); err != nil {
		l.failure = err
		return err
	}
	return nil
}

func (l *Log) reset(offset uint64) error {
	for _, v := range slices.Backward(l.segments) {
		if err := l.deleteSegment(v); err != nil {
			return err
		}
	}
	created, err := createSegment(l.fs, l.dir, offset)
	if err != nil {
		return err
	}
	l.segments = []*segment{created}
	l.start = offset
	return nil
}

func (l *Log) Enforce(policy Retention, now time.Time) (int, error) {
	l.write.Lock()
	defer l.write.Unlock()
	if err := l.writable(); err != nil {
		return 0, err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	var total int64
	for _, s := range l.segments {
		total += s.size
	}
	removed := 0
	for len(l.segments) > 1 {
		oversized := policy.MaxBytes > 0 && total > policy.MaxBytes
		expired := false
		if policy.MaxAge > 0 && !oversized {
			if err := l.load(0); err != nil {
				return removed, err
			}
			expired = now.Sub(time.UnixMilli(l.segments[0].lastTimestamp)) > policy.MaxAge
		}
		if !oversized && !expired {
			break
		}
		total -= l.segments[0].size
		if err := l.dropOldest(); err != nil {
			return removed, err
		}
		removed++
	}
	return removed, nil
}
