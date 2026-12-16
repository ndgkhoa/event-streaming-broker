package wire

import (
	"reflect"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/ndgkhoa/event-streaming-broker/internal/codec"
)

func samples() []Message {
	place := TopicPartition{Topic: "orders", Partition: 3}
	return []Message{
		&ProduceRequest{TopicPartition: place, Batch: []byte("batch")},
		&ProduceResponse{Offset: 8, Duplicate: true},
		&FetchRequest{TopicPartition: place, Offset: 9, MaxBytes: 10, MaxWait: 11 * time.Millisecond},
		&FetchResponse{End: 12, Batches: []FetchedBatch{{Base: 1, Data: []byte("x")}, {Base: 2, Data: []byte("y")}}},
		&ListOffsetsRequest{TopicPartition: place},
		&ListOffsetsResponse{Start: 1, End: 2},
		&CreateTopicRequest{Name: "a", Partitions: 2},
		&DeleteTopicRequest{Name: "a"},
		&ListTopicsRequest{},
		&ListTopicsResponse{Topics: []Topic{{Name: "a", Partitions: 1}}},
		&JoinGroupRequest{Group: "g", Member: "m", Topics: []string{"a", "b"}, SessionTimeout: time.Second},
		&JoinGroupResponse{Member: "m", Generation: 5, Partitions: []TopicPartition{place}},
		&HeartbeatRequest{Group: "g", Member: "m", Generation: 5},
		&LeaveGroupRequest{Group: "g", Member: "m"},
		&CommitOffsetsRequest{Group: "g", Generation: 1, Offsets: []CommittedOffset{{TopicPartition: place, Offset: 4}}},
		&FetchOffsetsRequest{Group: "g", Partitions: []TopicPartition{place}},
		&FetchOffsetsResponse{Offsets: []GroupOffset{{Committed: true, Offset: 4}, {}}},
	}
}

func fresh(m Message) Message { return reflect.New(reflect.TypeOf(m).Elem()).Interface().(Message) }

func TestMessagesRoundTrip(t *testing.T) {
	for _, want := range samples() {
		got := fresh(want)
		r := codec.NewReader(want.Append(nil))
		got.Decode(r)
		require.NoError(t, r.Finish(), "%T", want)
		require.Equal(t, want, got)
	}
}

func TestErrorResponseRoundTrip(t *testing.T) {
	want := &Error{Code: CodeNotLeader, Message: "go away", Leader: "host:1"}
	frame := EncodeResponse(7, nil, want)

	correlation, r, err := DecodeResponseHeader(frame[LengthSize:])
	require.NoError(t, err)
	require.Equal(t, uint32(7), correlation)
	var got *Error
	require.ErrorAs(t, DecodeResponse(r, &Empty{}), &got)
	require.Equal(t, want, got)
}

func FuzzDecodeMessages(f *testing.F) {
	for i, message := range samples() {
		f.Add(uint8(i), message.Append(nil))
	}
	f.Fuzz(func(t *testing.T, kind uint8, data []byte) {
		all := samples()
		message := fresh(all[int(kind)%len(all)])
		r := codec.NewReader(data)
		message.Decode(r)
		if r.Finish() != nil {
			return
		}
		again := fresh(message)
		r = codec.NewReader(message.Append(nil))
		again.Decode(r)
		require.NoError(t, r.Finish())
		require.Equal(t, message, again)
	})
}
