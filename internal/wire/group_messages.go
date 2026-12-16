package wire

import (
	"encoding/binary"
	"time"

	"github.com/ndgkhoa/event-streaming-broker/internal/codec"
)

const (
	offsetSize      = 8
	groupOffsetSize = offsetSize + 1
)

type JoinGroupRequest struct {
	Group          string
	Member         string
	Topics         []string
	SessionTimeout time.Duration
}

func (*JoinGroupRequest) API() API { return APIJoinGroup }

func (m *JoinGroupRequest) Append(dst []byte) []byte {
	dst = codec.AppendString(codec.AppendString(dst, m.Group), m.Member)
	return appendMillis(appendList(dst, m.Topics, codec.AppendString), m.SessionTimeout)
}

func (m *JoinGroupRequest) Decode(r *codec.Reader) {
	m.Group, m.Member = r.String(), r.String()
	m.Topics = readList(r, 1, (*codec.Reader).String)
	m.SessionTimeout = readMillis(r)
}

type JoinGroupResponse struct {
	Member     string
	Generation uint64
	Partitions []TopicPartition
}

func (m *JoinGroupResponse) Append(dst []byte) []byte {
	dst = binary.BigEndian.AppendUint64(codec.AppendString(dst, m.Member), m.Generation)
	return appendList(dst, m.Partitions, func(dst []byte, p TopicPartition) []byte { return p.append(dst) })
}

func (m *JoinGroupResponse) Decode(r *codec.Reader) {
	m.Member, m.Generation = r.String(), r.Uint64()
	m.Partitions = readList(r, minimumTopicPartitionSize, readTopicPartition)
}

type HeartbeatRequest struct {
	Group      string
	Member     string
	Generation uint64
}

func (*HeartbeatRequest) API() API { return APIHeartbeat }

func (m *HeartbeatRequest) Append(dst []byte) []byte {
	dst = codec.AppendString(codec.AppendString(dst, m.Group), m.Member)
	return binary.BigEndian.AppendUint64(dst, m.Generation)
}

func (m *HeartbeatRequest) Decode(r *codec.Reader) {
	m.Group, m.Member, m.Generation = r.String(), r.String(), r.Uint64()
}

type LeaveGroupRequest struct {
	Group  string
	Member string
}

func (*LeaveGroupRequest) API() API { return APILeaveGroup }

func (m *LeaveGroupRequest) Append(dst []byte) []byte {
	return codec.AppendString(codec.AppendString(dst, m.Group), m.Member)
}

func (m *LeaveGroupRequest) Decode(r *codec.Reader) { m.Group, m.Member = r.String(), r.String() }

type CommittedOffset struct {
	TopicPartition
	Offset uint64
}

type CommitOffsetsRequest struct {
	Group      string
	Member     string
	Generation uint64
	Offsets    []CommittedOffset
}

func (*CommitOffsetsRequest) API() API { return APICommitOffsets }

func (m *CommitOffsetsRequest) Append(dst []byte) []byte {
	dst = codec.AppendString(codec.AppendString(dst, m.Group), m.Member)
	dst = binary.BigEndian.AppendUint64(dst, m.Generation)
	return appendList(dst, m.Offsets, func(dst []byte, o CommittedOffset) []byte {
		return binary.BigEndian.AppendUint64(o.append(dst), o.Offset)
	})
}

func (m *CommitOffsetsRequest) Decode(r *codec.Reader) {
	m.Group, m.Member, m.Generation = r.String(), r.String(), r.Uint64()
	m.Offsets = readList(r, minimumTopicPartitionSize+offsetSize, func(r *codec.Reader) CommittedOffset {
		return CommittedOffset{TopicPartition: readTopicPartition(r), Offset: r.Uint64()}
	})
}

type FetchOffsetsRequest struct {
	Group      string
	Partitions []TopicPartition
}

func (*FetchOffsetsRequest) API() API { return APIFetchOffsets }

func (m *FetchOffsetsRequest) Append(dst []byte) []byte {
	return appendList(codec.AppendString(dst, m.Group), m.Partitions,
		func(dst []byte, p TopicPartition) []byte { return p.append(dst) })
}

func (m *FetchOffsetsRequest) Decode(r *codec.Reader) {
	m.Group, m.Partitions = r.String(), readList(r, minimumTopicPartitionSize, readTopicPartition)
}

type GroupOffset struct {
	Committed bool
	Offset    uint64
}

type FetchOffsetsResponse struct {
	Offsets []GroupOffset
}

func (m *FetchOffsetsResponse) Append(dst []byte) []byte {
	return appendList(dst, m.Offsets, func(dst []byte, o GroupOffset) []byte {
		return binary.BigEndian.AppendUint64(codec.AppendBool(dst, o.Committed), o.Offset)
	})
}

func (m *FetchOffsetsResponse) Decode(r *codec.Reader) {
	m.Offsets = readList(r, groupOffsetSize, func(r *codec.Reader) GroupOffset {
		return GroupOffset{Committed: r.Bool(), Offset: r.Uint64()}
	})
}
