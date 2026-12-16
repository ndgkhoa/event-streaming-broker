package server

import (
	"errors"

	"github.com/ndgkhoa/event-streaming-broker/internal/broker"
	"github.com/ndgkhoa/event-streaming-broker/internal/cluster"
	"github.com/ndgkhoa/event-streaming-broker/internal/group"
	"github.com/ndgkhoa/event-streaming-broker/internal/record"
	"github.com/ndgkhoa/event-streaming-broker/internal/storage"
	"github.com/ndgkhoa/event-streaming-broker/internal/wire"
)

var errorCodes = []struct {
	target error
	code   wire.Code
}{
	{cluster.ErrNotLeader, wire.CodeNotLeader},
	{storage.ErrClosed, wire.CodeNotLeader},
	{group.ErrStaleTerm, wire.CodeNotLeader},
	{cluster.ErrUncertain, wire.CodeUncertain},
	{broker.ErrUnavailable, wire.CodeUncertain},
	{cluster.ErrOverload, wire.CodeOverloaded},
	{record.ErrInvalidBatch, wire.CodeInvalidRequest},
	{group.ErrInvalidJoin, wire.CodeInvalidRequest},
	{broker.ErrUnknownTopic, wire.CodeUnknownTopic},
	{broker.ErrTopicExists, wire.CodeTopicExists},
	{broker.ErrInvalidTopic, wire.CodeInvalidTopic},
	{broker.ErrTooManyPartitions, wire.CodeInvalidTopic},
	{storage.ErrOutOfRange, wire.CodeOffsetOutOfRange},
	{group.ErrUnknownMember, wire.CodeUnknownMember},
	{group.ErrRebalance, wire.CodeRebalance},
	{broker.ErrStaleGeneration, wire.CodeRebalance},
	{broker.ErrStaleSequence, wire.CodeStaleSequence},
	{broker.ErrSequenceGap, wire.CodeSequenceGap},
}

// A leader that was just replaced may not know the newest topics and offsets yet.
func (s *Server) confirmRejection(err error) error {
	if errors.Is(err, broker.ErrUnknownTopic) || errors.Is(err, storage.ErrOutOfRange) {
		if unconfirmed := s.node.ConfirmLeadership(); unconfirmed != nil {
			return unconfirmed
		}
	}
	return err
}

func (s *Server) translate(err error) *wire.Error {
	if failure, ok := errors.AsType[*wire.Error](err); ok {
		return failure
	}
	for _, known := range errorCodes {
		if !errors.Is(err, known.target) {
			continue
		}
		failure := wire.Errorf(known.code, "%s", known.target)
		if known.code == wire.CodeNotLeader {
			if leader, ok := s.node.Leader(); ok && leader.ID != s.node.Self().ID {
				failure.Leader = leader.ClientAddr
			}
		}
		return failure
	}
	return wire.Errorf(wire.CodeInternal, "internal error")
}
