package storage

import (
	"bytes"
	"errors"
	"fmt"
	"io"
)

// Read returns frames from offset on, at least one if any exists.
func (l *Log) Read(offset uint64, maxBytes int) ([]Frame, error) {
	point, err := l.seek(offset)
	if err != nil || point.segment == nil {
		return nil, err
	}
	s, position, size := point.segment, point.position, point.size
	length := min(int64(maxBytes)+indexInterval+FrameHeaderSize, size-position)
	for {
		buffer := make([]byte, length)
		if _, err := s.file.ReadAt(buffer, position); err != nil && !errors.Is(err, io.EOF) {
			return nil, readError(err)
		}
		frames, needed, err := decodeFrames(buffer, offset, maxBytes)
		if err != nil {
			return nil, fmt.Errorf("read %s: %w", s.path, err)
		}
		if len(frames) > 0 {
			return frames, nil
		}
		if needed <= length || position+needed > size {
			return nil, fmt.Errorf("%w: offset %d missing from %s", ErrCorrupt, offset, s.path)
		}
		length = needed
	}
}

func decodeFrames(buffer []byte, offset uint64, maxBytes int) ([]Frame, int64, error) {
	var frames []Frame
	total, position := 0, 0
	for len(buffer)-position >= FrameHeaderSize {
		h, err := decodeHeader(buffer[position:])
		if err != nil {
			return nil, 0, err
		}
		end := position + h.size()
		if end > len(buffer) {
			return frames, int64(end), nil
		}
		if h.frame.Next() > offset {
			if len(frames) > 0 && total+h.size() > maxBytes {
				return frames, 0, nil
			}
			frame, err := ReadFrame(bytes.NewReader(buffer[position:end]))
			if err != nil {
				return nil, 0, err
			}
			frames = append(frames, frame)
			total += h.size()
		}
		position = end
	}
	return frames, int64(position + FrameHeaderSize), nil
}

type readPoint struct {
	segment  *segment
	position int64
	size     int64
}

func (l *Log) seek(offset uint64) (readPoint, error) {
	l.mu.RLock()
	point, loaded, err := l.seekLocked(offset)
	l.mu.RUnlock()
	if err != nil || loaded {
		return point, err
	}

	l.mu.Lock()
	defer l.mu.Unlock()
	if i := l.segmentAt(offset); i >= 0 && !l.closed {
		if err := l.load(i); err != nil {
			return readPoint{}, err
		}
	}
	point, _, err = l.seekLocked(offset)
	return point, err
}

func (l *Log) seekLocked(offset uint64) (point readPoint, loaded bool, err error) {
	if l.closed {
		return readPoint{}, false, ErrClosed
	}
	next := l.segments[len(l.segments)-1].next
	if offset < l.start || offset > next {
		return readPoint{}, false, fmt.Errorf("%w: %d not in [%d, %d]", ErrOutOfRange, offset, l.start, next)
	}
	if offset == next {
		return readPoint{}, true, nil
	}
	s := l.segments[l.segmentAt(offset)]
	if !s.loaded {
		return readPoint{}, false, nil
	}
	return readPoint{segment: s, position: s.lookup(offset), size: s.size}, true, nil
}
