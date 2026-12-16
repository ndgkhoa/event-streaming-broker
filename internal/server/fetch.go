package server

import (
	"context"

	"github.com/ndgkhoa/event-streaming-broker/internal/broker"
	"github.com/ndgkhoa/event-streaming-broker/internal/cluster"
	"github.com/ndgkhoa/event-streaming-broker/internal/codec"
	"github.com/ndgkhoa/event-streaming-broker/internal/storage"
	"github.com/ndgkhoa/event-streaming-broker/internal/wire"
)

func (s *Server) fetch(ctx context.Context, r *codec.Reader) (response wire.Message, release func(), err error) {
	m, err := decode[wire.FetchRequest](r)
	if err != nil {
		return nil, noRelease, err
	}
	p, err := s.waitForMessages(ctx, m)
	if err != nil {
		return nil, noRelease, err
	}
	limit := min(max(int(m.MaxBytes), 1), s.config.MaxFetchBytes)
	reserved := int64(max(limit, s.config.MaxBatchBytes))
	if err := s.responses.Acquire(ctx, reserved); err != nil {
		return nil, noRelease, cluster.ErrOverload
	}
	response, err = s.readBatches(p, m.Offset, limit)
	return response, func() { s.responses.Release(reserved) }, err
}

func noRelease() {}

func (s *Server) waitForMessages(ctx context.Context, m *wire.FetchRequest) (*broker.Partition, error) {
	if _, ok := s.node.ServingTerm(); !ok {
		return nil, cluster.ErrNotLeader
	}
	_, p, err := s.node.Broker().Partition(m.Topic, m.Partition)
	if err != nil {
		return nil, err
	}
	if m.Offset < p.Start() || m.Offset > p.Next() {
		return nil, storage.ErrOutOfRange
	}
	if wait := min(m.MaxWait, s.config.MaxFetchWait); wait > 0 {
		ctx, cancel := context.WithTimeout(ctx, wait)
		defer cancel()
		p.Wait(ctx, m.Offset)
	}
	if _, ok := s.node.ServingTerm(); !ok {
		return nil, cluster.ErrNotLeader
	}
	return p, nil
}

func (s *Server) readBatches(p *broker.Partition, offset uint64, limit int) (wire.Message, error) {
	frames, err := p.Read(offset, limit)
	if err != nil {
		return nil, err
	}
	response := &wire.FetchResponse{End: p.Next()}
	total := 0
	for _, frame := range frames {
		response.Batches = append(response.Batches, wire.FetchedBatch{Base: frame.Base, Data: frame.Payload})
		total += len(frame.Payload)
	}
	s.config.ObserveFetchedBytes(total)
	return response, nil
}
