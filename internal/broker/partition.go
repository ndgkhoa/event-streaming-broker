package broker

import (
	"context"
	"sync"

	"github.com/ndgkhoa/event-streaming-broker/internal/record"
	"github.com/ndgkhoa/event-streaming-broker/internal/storage"
)

const maxProducersPerPartition = 4096

type producerState struct {
	sequence uint64
	base     uint64
}

type Partition struct {
	log       *storage.Log
	producers map[uint64]producerState

	mu      sync.Mutex
	changed chan struct{}
}

func newPartition(log *storage.Log) *Partition {
	return &Partition{log: log, producers: map[uint64]producerState{}, changed: make(chan struct{})}
}

func (p *Partition) append(command Append, info record.Info) (Result, error) {
	if info.ProducerID != 0 {
		if last, ok := p.producers[info.ProducerID]; ok {
			switch {
			case info.Sequence == last.sequence:
				return Result{Offset: last.base, Duplicate: true}, nil
			case info.Sequence < last.sequence:
				return Result{Err: ErrStaleSequence}, nil
			case info.Sequence != last.sequence+1:
				return Result{Err: ErrSequenceGap}, nil
			}
		}
	}
	base, err := p.log.Append(storage.Entry{Count: info.Count, Timestamp: command.Timestamp, Payload: command.Batch})
	if err != nil {
		return Result{}, err
	}
	if info.ProducerID != 0 {
		p.producers[info.ProducerID] = producerState{sequence: info.Sequence, base: base}
		p.evictOldestProducer()
	}
	p.announce()
	return Result{Offset: base}, nil
}

func (p *Partition) evictOldestProducer() {
	if len(p.producers) <= maxProducersPerPartition {
		return
	}
	var oldest uint64
	found := false
	for id, state := range p.producers {
		if !found || state.base < p.producers[oldest].base {
			oldest, found = id, true
		}
	}
	delete(p.producers, oldest)
}

func (p *Partition) announce() {
	p.mu.Lock()
	defer p.mu.Unlock()
	close(p.changed)
	p.changed = make(chan struct{})
}

func (p *Partition) Start() uint64 { return p.log.Start() }

func (p *Partition) Next() uint64 { return p.log.Next() }

func (p *Partition) Bytes() int64 { return p.log.Bytes() }

// Read returns batches from offset on, at least one if any exists.
func (p *Partition) Read(offset uint64, maxBytes int) ([]storage.Frame, error) {
	return p.log.Read(offset, maxBytes)
}

func (p *Partition) Wait(ctx context.Context, offset uint64) {
	for {
		p.mu.Lock()
		changed := p.changed
		p.mu.Unlock()
		if p.log.Next() > offset || p.log.Start() > offset {
			return
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return
		}
	}
}
