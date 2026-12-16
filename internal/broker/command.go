package broker

import (
	"encoding/binary"
	"fmt"

	"github.com/ndgkhoa/event-streaming-broker/internal/codec"
)

type commandType uint8

const (
	commandCreateTopic commandType = iota + 1
	commandDeleteTopic
	commandAppend
	commandCommitOffsets
)

type CreateTopic struct {
	Name       string
	Partitions uint32
}

type DeleteTopic struct {
	Name string
}

type Append struct {
	TopicID   uint64
	Partition uint32
	Timestamp int64
	Batch     []byte
}

type PartitionID struct {
	TopicID   uint64
	Partition uint32
}

type PartitionOffset struct {
	PartitionID
	Offset uint64
}

type CommitOffsets struct {
	Group      string
	Generation uint64
	Offsets    []PartitionOffset
}

func (c CreateTopic) Encode() []byte {
	out := codec.AppendString([]byte{byte(commandCreateTopic)}, c.Name)
	return binary.BigEndian.AppendUint32(out, c.Partitions)
}

func (c DeleteTopic) Encode() []byte {
	return codec.AppendString([]byte{byte(commandDeleteTopic)}, c.Name)
}

func (c Append) Encode() []byte {
	out := make([]byte, 0, len(c.Batch)+32)
	out = append(out, byte(commandAppend))
	out = binary.BigEndian.AppendUint64(out, c.TopicID)
	out = binary.BigEndian.AppendUint32(out, c.Partition)
	out = binary.BigEndian.AppendUint64(out, uint64(c.Timestamp))
	return codec.AppendBytes(out, c.Batch)
}

func (c CommitOffsets) Encode() []byte {
	out := codec.AppendString([]byte{byte(commandCommitOffsets)}, c.Group)
	out = binary.BigEndian.AppendUint64(out, c.Generation)
	return appendOffsets(out, c.Offsets)
}

func decodeCommand(data []byte) (any, error) {
	r := codec.NewReader(data)
	var command any
	switch kind := commandType(r.Uint8()); kind {
	case commandCreateTopic:
		command = CreateTopic{Name: r.String(), Partitions: r.Uint32()}
	case commandDeleteTopic:
		command = DeleteTopic{Name: r.String()}
	case commandAppend:
		command = Append{TopicID: r.Uint64(), Partition: r.Uint32(), Timestamp: r.Int64(), Batch: r.Bytes()}
	case commandCommitOffsets:
		command = CommitOffsets{Group: r.String(), Generation: r.Uint64(), Offsets: readOffsets(r)}
	default:
		return nil, fmt.Errorf("broker: unknown command %d", kind)
	}
	return command, r.Finish()
}

const offsetSize = 20

func appendOffsets(out []byte, offsets []PartitionOffset) []byte {
	out = codec.AppendCount(out, len(offsets))
	for _, o := range offsets {
		out = binary.BigEndian.AppendUint64(out, o.TopicID)
		out = binary.BigEndian.AppendUint32(out, o.Partition)
		out = binary.BigEndian.AppendUint64(out, o.Offset)
	}
	return out
}

func readOffsets(r *codec.Reader) []PartitionOffset {
	offsets := make([]PartitionOffset, r.Count(offsetSize))
	for i := range offsets {
		offsets[i] = PartitionOffset{
			TopicID: r.Uint64(), Partition: r.Uint32(),
			Offset: r.Uint64(),
		}
	}
	return offsets
}
