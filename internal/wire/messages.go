package wire

import (
	"encoding/binary"
	"time"

	"github.com/ndgkhoa/event-streaming-broker/internal/codec"
)

const (
	minimumTopicPartitionSize = 5
	minimumTopicSize          = 5
	minimumBatchSize          = 9
)

type TopicPartition struct {
	Topic     string
	Partition uint32
}

func (p TopicPartition) append(dst []byte) []byte {
	return binary.BigEndian.AppendUint32(codec.AppendString(dst, p.Topic), p.Partition)
}

func readTopicPartition(r *codec.Reader) TopicPartition {
	return TopicPartition{Topic: r.String(), Partition: r.Uint32()}
}

func appendList[T any](dst []byte, items []T, encode func([]byte, T) []byte) []byte {
	dst = codec.AppendCount(dst, len(items))
	for _, item := range items {
		dst = encode(dst, item)
	}
	return dst
}

func readList[T any](r *codec.Reader, minimumSize int, decode func(*codec.Reader) T) []T {
	count := r.Count(minimumSize)
	if count == 0 {
		return nil
	}
	items := make([]T, count)
	for i := range items {
		items[i] = decode(r)
	}
	return items
}

func appendMillis(dst []byte, d time.Duration) []byte {
	return binary.BigEndian.AppendUint32(dst, uint32(d.Milliseconds()))
}

func readMillis(r *codec.Reader) time.Duration {
	return time.Duration(r.Uint32()) * time.Millisecond
}

type ProduceRequest struct {
	TopicPartition
	Batch []byte
}

func (*ProduceRequest) API() API { return APIProduce }

func (m *ProduceRequest) Append(dst []byte) []byte {
	return codec.AppendBytes(m.append(dst), m.Batch)
}

func (m *ProduceRequest) Decode(r *codec.Reader) {
	m.TopicPartition, m.Batch = readTopicPartition(r), r.Bytes()
}

type ProduceResponse struct {
	Offset    uint64
	Duplicate bool
}

func (m *ProduceResponse) Append(dst []byte) []byte {
	return codec.AppendBool(binary.BigEndian.AppendUint64(dst, m.Offset), m.Duplicate)
}

func (m *ProduceResponse) Decode(r *codec.Reader) { m.Offset, m.Duplicate = r.Uint64(), r.Bool() }

type FetchRequest struct {
	TopicPartition
	Offset   uint64
	MaxBytes uint32
	MaxWait  time.Duration
}

func (*FetchRequest) API() API { return APIFetch }

func (m *FetchRequest) Append(dst []byte) []byte {
	dst = binary.BigEndian.AppendUint64(m.append(dst), m.Offset)
	return appendMillis(binary.BigEndian.AppendUint32(dst, m.MaxBytes), m.MaxWait)
}

func (m *FetchRequest) Decode(r *codec.Reader) {
	m.TopicPartition = readTopicPartition(r)
	m.Offset, m.MaxBytes, m.MaxWait = r.Uint64(), r.Uint32(), readMillis(r)
}

type FetchedBatch struct {
	Base uint64
	Data []byte
}

type FetchResponse struct {
	End     uint64
	Batches []FetchedBatch
}

func (m *FetchResponse) Append(dst []byte) []byte {
	dst = binary.BigEndian.AppendUint64(dst, m.End)
	return appendList(dst, m.Batches, func(dst []byte, b FetchedBatch) []byte {
		return codec.AppendBytes(binary.BigEndian.AppendUint64(dst, b.Base), b.Data)
	})
}

func (m *FetchResponse) Decode(r *codec.Reader) {
	m.End = r.Uint64()
	m.Batches = readList(r, minimumBatchSize, func(r *codec.Reader) FetchedBatch {
		return FetchedBatch{Base: r.Uint64(), Data: r.Bytes()}
	})
}

type ListOffsetsRequest struct {
	TopicPartition
}

func (*ListOffsetsRequest) API() API { return APIListOffsets }

func (m *ListOffsetsRequest) Append(dst []byte) []byte { return m.append(dst) }

func (m *ListOffsetsRequest) Decode(r *codec.Reader) { m.TopicPartition = readTopicPartition(r) }

type ListOffsetsResponse struct {
	Start uint64
	End   uint64
}

func (m *ListOffsetsResponse) Append(dst []byte) []byte {
	return binary.BigEndian.AppendUint64(binary.BigEndian.AppendUint64(dst, m.Start), m.End)
}

func (m *ListOffsetsResponse) Decode(r *codec.Reader) { m.Start, m.End = r.Uint64(), r.Uint64() }

type Topic struct {
	Name       string
	Partitions uint32
}

func appendTopic(dst []byte, t Topic) []byte {
	return binary.BigEndian.AppendUint32(codec.AppendString(dst, t.Name), t.Partitions)
}

func readTopic(r *codec.Reader) Topic { return Topic{Name: r.String(), Partitions: r.Uint32()} }

type CreateTopicRequest struct {
	Topic
}

func (*CreateTopicRequest) API() API { return APICreateTopic }

func (m *CreateTopicRequest) Append(dst []byte) []byte { return appendTopic(dst, m.Topic) }

func (m *CreateTopicRequest) Decode(r *codec.Reader) { m.Topic = readTopic(r) }

type DeleteTopicRequest struct {
	Name string
}

func (*DeleteTopicRequest) API() API { return APIDeleteTopic }

func (m *DeleteTopicRequest) Append(dst []byte) []byte { return codec.AppendString(dst, m.Name) }

func (m *DeleteTopicRequest) Decode(r *codec.Reader) { m.Name = r.String() }

type ListTopicsRequest struct {
	Empty
}

func (*ListTopicsRequest) API() API { return APIListTopics }

type ListTopicsResponse struct {
	Topics []Topic
}

func (m *ListTopicsResponse) Append(dst []byte) []byte { return appendList(dst, m.Topics, appendTopic) }

func (m *ListTopicsResponse) Decode(r *codec.Reader) {
	m.Topics = readList(r, minimumTopicSize, readTopic)
}
