package storage

import (
	"bytes"
	"fmt"
	"io"
)

type Export struct {
	io.Reader
	Start uint64
	End   uint64
	Size  int64
}

func (l *Log) Export(end uint64) (Export, error) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	if l.closed {
		return Export{}, ErrClosed
	}
	start := l.segments[0].base
	if next := l.segments[len(l.segments)-1].next; end > next {
		return Export{}, fmt.Errorf("%w: export to %d, log ends at %d", ErrOutOfRange, end, next)
	}
	if end <= start {
		return Export{Reader: bytes.NewReader(nil), Start: end, End: end}, nil
	}
	var readers []io.Reader
	export := Export{Start: start, End: end}
	for _, s := range l.segments {
		if s.base >= end {
			break
		}
		limit := s.size
		if end < s.next {
			position, err := s.locate(end, s.size)
			if err != nil {
				return Export{}, err
			}
			limit = position
		}
		readers = append(readers, io.NewSectionReader(s.file, segmentHeaderSize, limit-segmentHeaderSize))
		export.Size += limit - segmentHeaderSize
	}
	export.Reader = io.MultiReader(readers...)
	return export, nil
}
