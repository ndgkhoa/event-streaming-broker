package wire

import "fmt"

type Code uint16

const (
	CodeInternal Code = iota + 1
	CodeNotLeader
	CodeUncertain
	CodeOverloaded
	CodeInvalidRequest
	CodeUnsupported
	CodeTooLarge
	CodeUnknownTopic
	CodeTopicExists
	CodeInvalidTopic
	CodeOffsetOutOfRange
	CodeUnknownMember
	CodeRebalance
	CodeStaleSequence
	CodeSequenceGap
)

type Error struct {
	Code    Code
	Message string
	Leader  string
}

func (e *Error) Error() string { return e.Message }

func (e *Error) Is(target error) bool {
	other, ok := target.(*Error)
	return ok && other.Code == e.Code
}

func (e *Error) Retriable() bool {
	switch e.Code {
	case CodeNotLeader, CodeUncertain, CodeOverloaded:
		return true
	default:
		return false
	}
}

func Errorf(code Code, format string, args ...any) *Error {
	return &Error{Code: code, Message: fmt.Sprintf(format, args...)}
}
