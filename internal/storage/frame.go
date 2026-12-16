package storage

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
)

const (
	FrameHeaderSize = 28
	MaxPayload      = 64 << 20
)

var (
	ErrCorrupt = errors.New("storage: corrupt data")

	castagnoli = crc32.MakeTable(crc32.Castagnoli)
)

type Frame struct {
	Base      uint64
	Count     uint32
	Timestamp int64
	Payload   []byte
}

func (f Frame) Next() uint64 { return f.Base + uint64(f.Count) }

func (f Frame) Size() int { return FrameHeaderSize + len(f.Payload) }

func AppendFrame(dst []byte, f Frame) []byte {
	start := len(dst)
	dst = binary.BigEndian.AppendUint32(dst, uint32(len(f.Payload)))
	dst = binary.BigEndian.AppendUint32(dst, 0)
	dst = binary.BigEndian.AppendUint64(dst, f.Base)
	dst = binary.BigEndian.AppendUint32(dst, f.Count)
	dst = binary.BigEndian.AppendUint64(dst, uint64(f.Timestamp))
	dst = append(dst, f.Payload...)
	encoded := dst[start:]
	binary.BigEndian.PutUint32(encoded[4:], checksum(encoded[:FrameHeaderSize], encoded[FrameHeaderSize:]))
	return dst
}

type frameHeader struct {
	frame  Frame
	length int
	crc    uint32
}

func decodeHeader(b []byte) (frameHeader, error) {
	h := frameHeader{
		length: int(binary.BigEndian.Uint32(b)),
		crc:    binary.BigEndian.Uint32(b[4:]),
		frame: Frame{
			Base:      binary.BigEndian.Uint64(b[8:]),
			Count:     binary.BigEndian.Uint32(b[16:]),
			Timestamp: int64(binary.BigEndian.Uint64(b[20:])),
		},
	}
	if h.length > MaxPayload || h.frame.Count == 0 {
		return frameHeader{}, fmt.Errorf("%w: invalid frame header", ErrCorrupt)
	}
	return h, nil
}

func (h frameHeader) size() int { return FrameHeaderSize + h.length }

func checksum(header, payload []byte) uint32 {
	sum := crc32.Update(0, castagnoli, header[:4])
	sum = crc32.Update(sum, castagnoli, header[8:FrameHeaderSize])
	return crc32.Update(sum, castagnoli, payload)
}

func ReadFrame(r io.Reader) (Frame, error) {
	var header [FrameHeaderSize]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return Frame{}, err
	}
	h, err := decodeHeader(header[:])
	if err != nil {
		return Frame{}, err
	}
	h.frame.Payload = make([]byte, h.length)
	if _, err := io.ReadFull(r, h.frame.Payload); err != nil {
		if errors.Is(err, io.EOF) {
			err = io.ErrUnexpectedEOF
		}
		return Frame{}, err
	}
	if checksum(header[:], h.frame.Payload) != h.crc {
		return Frame{}, fmt.Errorf("%w: checksum mismatch at offset %d", ErrCorrupt, h.frame.Base)
	}
	return h.frame, nil
}
