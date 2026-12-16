package codec

import (
	"encoding/binary"
	"errors"
)

var ErrMalformed = errors.New("codec: malformed data")

type Reader struct {
	data []byte
	err  error
}

func NewReader(data []byte) *Reader { return &Reader{data: data} }

func (r *Reader) Err() error { return r.err }

func (r *Reader) Len() int { return len(r.data) }

func (r *Reader) Finish() error {
	if r.err == nil && len(r.data) != 0 {
		r.err = ErrMalformed
	}
	return r.err
}

func (r *Reader) take(n int) []byte {
	if r.err != nil || n < 0 || n > len(r.data) {
		r.err = ErrMalformed
		return nil
	}
	taken := r.data[:n:n]
	r.data = r.data[n:]
	return taken
}

func (r *Reader) Uint8() uint8 {
	if b := r.take(1); b != nil {
		return b[0]
	}
	return 0
}

func (r *Reader) Uint16() uint16 {
	if b := r.take(2); b != nil {
		return binary.BigEndian.Uint16(b)
	}
	return 0
}

func (r *Reader) Uint32() uint32 {
	if b := r.take(4); b != nil {
		return binary.BigEndian.Uint32(b)
	}
	return 0
}

func (r *Reader) Uint64() uint64 {
	if b := r.take(8); b != nil {
		return binary.BigEndian.Uint64(b)
	}
	return 0
}

func (r *Reader) Int64() int64 { return int64(r.Uint64()) }

func (r *Reader) Bool() bool { return r.Uint8() != 0 }

func (r *Reader) Uvarint() uint64 {
	if r.err != nil {
		return 0
	}
	value, n := binary.Uvarint(r.data)
	if n <= 0 {
		r.err = ErrMalformed
		return 0
	}
	r.data = r.data[n:]
	return value
}

func (r *Reader) Varint() int64 {
	value := r.Uvarint()
	return int64(value>>1) ^ -int64(value&1)
}

// Bytes reads a length and that many bytes, without copying them.
func (r *Reader) Bytes() []byte {
	length := r.Uvarint()
	if length == 0 {
		return nil
	}
	if length-1 > uint64(len(r.data)) {
		r.err = ErrMalformed
		return nil
	}
	return r.take(int(length - 1))
}

func (r *Reader) String() string { return string(r.Bytes()) }

// Count reads a list length and rejects one that cannot fit in the remaining bytes.
func (r *Reader) Count(minimumSize int) int {
	count := r.Uvarint()
	if r.err != nil || count > uint64(len(r.data)/minimumSize) {
		r.err = ErrMalformed
		return 0
	}
	return int(count)
}

func AppendBytes(dst, value []byte) []byte {
	if value == nil {
		return append(dst, 0)
	}
	dst = binary.AppendUvarint(dst, uint64(len(value))+1)
	return append(dst, value...)
}

func AppendString(dst []byte, value string) []byte {
	dst = binary.AppendUvarint(dst, uint64(len(value))+1)
	return append(dst, value...)
}

func AppendCount(dst []byte, count int) []byte {
	return binary.AppendUvarint(dst, uint64(count))
}

func AppendBool(dst []byte, value bool) []byte {
	if value {
		return append(dst, 1)
	}
	return append(dst, 0)
}
