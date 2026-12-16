package wire

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"

	"github.com/ndgkhoa/event-streaming-broker/internal/codec"
)

const (
	Version            = 1
	RequestHeaderSize  = 6
	ResponseHeaderSize = 6
	LengthSize         = 4
)

var ErrFrameTooLarge = errors.New("wire: frame exceeds the size limit")

type API uint8

const (
	APIProduce API = iota + 1
	APIFetch
	APIListOffsets
	APICreateTopic
	APIDeleteTopic
	APIListTopics
	APIJoinGroup
	APIHeartbeat
	APILeaveGroup
	APICommitOffsets
	APIFetchOffsets
)

var apiNames = map[API]string{
	APIProduce: "produce", APIFetch: "fetch", APIListOffsets: "list_offsets", APICreateTopic: "create_topic",
	APIDeleteTopic: "delete_topic", APIListTopics: "list_topics", APIJoinGroup: "join_group",
	APIHeartbeat: "heartbeat", APILeaveGroup: "leave_group", APICommitOffsets: "commit_offsets",
	APIFetchOffsets: "fetch_offsets",
}

func (a API) String() string {
	if name, ok := apiNames[a]; ok {
		return name
	}
	return "unknown"
}

type Message interface {
	Append(dst []byte) []byte
	Decode(r *codec.Reader)
}

type Request interface {
	Message
	API() API
}

type Empty struct{}

func (*Empty) Append(dst []byte) []byte { return dst }

func (*Empty) Decode(*codec.Reader) {}

const initialFrameCapacity = 256

func ReadLength(r io.Reader, limit int) (int, error) {
	var header [LengthSize]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return 0, err
	}
	length := binary.BigEndian.Uint32(header[:])
	if uint64(length) > uint64(limit) {
		return 0, fmt.Errorf("%w: %d bytes, limit %d", ErrFrameTooLarge, length, limit)
	}
	return int(length), nil
}

func EncodeRequest(correlation uint32, request Request) []byte {
	out := make([]byte, LengthSize, initialFrameCapacity)
	out = append(out, byte(request.API()), Version)
	out = binary.BigEndian.AppendUint32(out, correlation)
	return finish(request.Append(out))
}

func EncodeResponse(correlation uint32, response Message, failure *Error) []byte {
	out := make([]byte, LengthSize, initialFrameCapacity)
	out = binary.BigEndian.AppendUint32(out, correlation)
	if failure != nil {
		out = binary.BigEndian.AppendUint16(out, uint16(failure.Code))
		out = codec.AppendString(out, failure.Message)
		return finish(codec.AppendString(out, failure.Leader))
	}
	out = binary.BigEndian.AppendUint16(out, 0)
	return finish(response.Append(out))
}

func finish(out []byte) []byte {
	binary.BigEndian.PutUint32(out, uint32(len(out)-LengthSize))
	return out
}

type RequestHeader struct {
	API         API
	Version     uint8
	Correlation uint32
}

func DecodeRequestHeader(body []byte) (RequestHeader, *codec.Reader, error) {
	r := codec.NewReader(body)
	header := RequestHeader{API: API(r.Uint8()), Version: r.Uint8(), Correlation: r.Uint32()}
	return header, r, r.Err()
}

func DecodeResponseHeader(body []byte) (uint32, *codec.Reader, error) {
	r := codec.NewReader(body)
	return r.Uint32(), r, r.Err()
}

func DecodeResponse(r *codec.Reader, response Message) error {
	if code := Code(r.Uint16()); code != 0 {
		failure := &Error{Code: code, Message: r.String(), Leader: r.String()}
		if err := r.Finish(); err != nil {
			return err
		}
		return failure
	}
	response.Decode(r)
	return r.Finish()
}
