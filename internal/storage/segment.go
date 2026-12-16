package storage

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"sort"
	"strconv"
	"strings"

	"github.com/ndgkhoa/event-streaming-broker/internal/fsys"
)

const (
	segmentHeaderSize = 16
	segmentSuffix     = ".log"
	indexInterval     = 4 << 10
	scanBufferSize    = 256 << 10
)

var segmentHeader = [segmentHeaderSize]byte{'T', 'I', 'D', 'E', 'L', 'O', 'G', 1}

type indexEntry struct {
	offset   uint64
	position int64
}

type segment struct {
	path          string
	file          fsys.File
	base          uint64
	next          uint64
	size          int64
	lastTimestamp int64
	index         []indexEntry
	loaded        bool
}

func segmentPath(dir string, base uint64) string {
	return filepath.Join(dir, fmt.Sprintf("%020d%s", base, segmentSuffix))
}

func parseSegmentName(name string) (uint64, bool) {
	digits, ok := strings.CutSuffix(name, segmentSuffix)
	if !ok {
		return 0, false
	}
	base, err := strconv.ParseUint(digits, 10, 64)
	return base, err == nil
}

func createSegment(fs fsys.FS, dir string, base uint64) (*segment, error) {
	path := segmentPath(dir, base)
	file, err := fs.Create(path)
	if err != nil {
		return nil, err
	}
	if _, err := file.WriteAt(segmentHeader[:], 0); err != nil {
		return nil, errors.Join(err, file.Close())
	}
	if err := errors.Join(file.Sync(), fs.SyncDir(dir)); err != nil {
		return nil, errors.Join(err, file.Close())
	}
	return &segment{path: path, file: file, base: base, next: base, size: segmentHeaderSize, loaded: true}, nil
}

func openSegment(fs fsys.FS, dir string, base uint64) (*segment, error) {
	path := segmentPath(dir, base)
	file, err := fs.Open(path)
	if err != nil {
		return nil, err
	}
	size, err := file.Size()
	if err != nil {
		return nil, errors.Join(err, file.Close())
	}
	return &segment{path: path, file: file, base: base, next: base, size: size}, nil
}

func (s *segment) hasValidHeader() (bool, error) {
	if s.size < segmentHeaderSize {
		return false, nil
	}
	var header [segmentHeaderSize]byte
	if _, err := s.file.ReadAt(header[:], 0); err != nil {
		return false, err
	}
	return header == segmentHeader, nil
}

func (s *segment) scan() (int64, error) {
	s.index, s.next, s.lastTimestamp = nil, s.base, 0
	position := int64(segmentHeaderSize)
	reader := bufio.NewReaderSize(io.NewSectionReader(s.file, position, s.size-position), scanBufferSize)
	for {
		frame, err := ReadFrame(reader)
		if errors.Is(err, io.EOF) {
			s.loaded = true
			return position, nil
		}
		if err == nil && frame.Base != s.next {
			err = fmt.Errorf("%w: expected offset %d, found %d", ErrCorrupt, s.next, frame.Base)
		}
		if err != nil {
			return position, err
		}
		s.observe(frame, position)
		position += int64(frame.Size())
	}
}

func (s *segment) observe(frame Frame, position int64) {
	if len(s.index) == 0 || position-s.index[len(s.index)-1].position >= indexInterval {
		s.index = append(s.index, indexEntry{offset: frame.Base, position: position})
	}
	s.next = frame.Next()
	s.lastTimestamp = frame.Timestamp
}

func (s *segment) lookup(offset uint64) int64 {
	i := sort.Search(len(s.index), func(i int) bool { return s.index[i].offset > offset })
	if i == 0 {
		return segmentHeaderSize
	}
	return s.index[i-1].position
}

func (s *segment) locate(offset uint64, size int64) (int64, error) {
	position := s.lookup(offset)
	var header [FrameHeaderSize]byte
	for position < size {
		if _, err := s.file.ReadAt(header[:], position); err != nil {
			return 0, err
		}
		h, err := decodeHeader(header[:])
		if err != nil {
			return 0, err
		}
		if h.frame.Next() > offset {
			if h.frame.Base != offset {
				return 0, fmt.Errorf("storage: offset %d is inside a batch", offset)
			}
			return position, nil
		}
		position += int64(h.size())
	}
	return position, nil
}
