package record

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"

	"github.com/ndgkhoa/event-streaming-broker/internal/codec"
)

const (
	formatVersion     = 1
	minimumRecordSize = 4
	minimumHeaderSize = 2
)

var ErrInvalidBatch = errors.New("record: invalid batch")

type Header struct {
	Key   string
	Value []byte
}

type Record struct {
	Key       []byte
	Value     []byte
	Headers   []Header
	Timestamp int64
}

type Info struct {
	ProducerID uint64
	Sequence   uint64
	Timestamp  int64
	Count      uint32
}

type Batch struct {
	Info
	Records []Record
}

func Encode(producerID, sequence uint64, records []Record) ([]byte, error) {
	if len(records) == 0 || len(records) > math.MaxUint32 {
		return nil, fmt.Errorf("%w: %d records", ErrInvalidBatch, len(records))
	}
	latest := records[0].Timestamp
	for _, r := range records {
		latest = max(latest, r.Timestamp)
	}
	out := []byte{formatVersion, 0}
	out = binary.BigEndian.AppendUint64(out, producerID)
	out = binary.BigEndian.AppendUint64(out, sequence)
	out = binary.BigEndian.AppendUint64(out, uint64(latest))
	out = binary.BigEndian.AppendUint32(out, uint32(len(records)))
	for _, r := range records {
		out = binary.AppendVarint(out, r.Timestamp-latest)
		out = codec.AppendBytes(out, r.Key)
		out = codec.AppendBytes(out, r.Value)
		out = codec.AppendCount(out, len(r.Headers))
		for _, h := range r.Headers {
			out = codec.AppendString(out, h.Key)
			out = codec.AppendBytes(out, h.Value)
		}
	}
	return out, nil
}

func Inspect(data []byte) (Info, error) {
	info, _, err := inspect(data)
	return info, err
}

func inspect(data []byte) (Info, *codec.Reader, error) {
	r := codec.NewReader(data)
	version, attributes := r.Uint8(), r.Uint8()
	info := Info{ProducerID: r.Uint64(), Sequence: r.Uint64(), Timestamp: r.Int64(), Count: r.Uint32()}
	if r.Err() != nil {
		return Info{}, nil, fmt.Errorf("%w: %w", ErrInvalidBatch, r.Err())
	}
	if version != formatVersion || attributes != 0 {
		return Info{}, nil, fmt.Errorf("%w: version %d, attributes %d", ErrInvalidBatch, version, attributes)
	}
	if info.Count == 0 || uint64(info.Count)*minimumRecordSize > uint64(r.Len()) {
		return Info{}, nil, fmt.Errorf("%w: %d records in %d bytes", ErrInvalidBatch, info.Count, r.Len())
	}
	return info, r, nil
}

func Decode(data []byte) (Batch, error) {
	info, r, err := inspect(data)
	if err != nil {
		return Batch{}, err
	}
	batch := Batch{Info: info, Records: make([]Record, info.Count)}
	for i := range batch.Records {
		current := &batch.Records[i]
		current.Timestamp = info.Timestamp + r.Varint()
		current.Key = r.Bytes()
		current.Value = r.Bytes()
		if count := r.Count(minimumHeaderSize); count > 0 {
			current.Headers = make([]Header, count)
			for j := range current.Headers {
				current.Headers[j] = Header{Key: r.String(), Value: r.Bytes()}
			}
		}
		if r.Err() != nil {
			break
		}
	}
	if err := r.Finish(); err != nil {
		return Batch{}, fmt.Errorf("%w: %w", ErrInvalidBatch, err)
	}
	return batch, nil
}
