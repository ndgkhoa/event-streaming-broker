package client

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/ndgkhoa/event-streaming-broker/internal/record"
	"github.com/ndgkhoa/event-streaming-broker/internal/wire"
)

type producerWorker struct {
	producer   *Producer
	place      wire.TopicPartition
	queue      chan outgoing
	producerID uint64
	sequence   uint64

	intake  sync.RWMutex
	stopped bool
}

func (w *producerWorker) enqueue(ctx context.Context, item outgoing) error {
	w.intake.RLock()
	defer w.intake.RUnlock()
	if w.stopped {
		return ErrClosed
	}
	select {
	case w.queue <- item:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (w *producerWorker) stop() {
	w.intake.Lock()
	defer w.intake.Unlock()
	if !w.stopped {
		w.stopped = true
		close(w.queue)
	}
}

func (w *producerWorker) renewIdentity() {
	w.producerID, w.sequence = rand.Uint64N(1<<64-1)+1, 0
}

func (w *producerWorker) run() {
	first, ok := <-w.queue
	for ok {
		batch, carried := w.collect(first)
		w.deliver(batch)
		if carried != nil {
			first = *carried
			continue
		}
		first, ok = <-w.queue
	}
}

func (w *producerWorker) collect(first outgoing) (batch []outgoing, carried *outgoing) {
	batch = []outgoing{first}
	size := batchOverhead + first.size
	var linger <-chan time.Time
	if w.producer.config.Linger > 0 {
		timer := time.NewTimer(w.producer.config.Linger)
		defer timer.Stop()
		linger = timer.C
	}
	for {
		var item outgoing
		var ok bool
		select {
		case item, ok = <-w.queue:
		default:
			if linger == nil {
				return batch, nil
			}
			select {
			case item, ok = <-w.queue:
			case <-linger:
				return batch, nil
			}
		}
		if !ok {
			return batch, nil
		}
		if size+item.size > w.producer.config.MaxBatchBytes {
			return batch, &item
		}
		batch = append(batch, item)
		size += item.size
	}
}

func (w *producerWorker) deliver(batch []outgoing) {
	offset, err := w.send(batch)
	if err != nil {
		w.renewIdentity()
		if errors.Is(err, ErrUnknownTopic) {
			w.producer.forgetTopic(w.place.Topic)
		}
	}
	for i, item := range batch {
		item.ack.complete(w.place.Partition, offset+uint64(i), err)
	}
}

func (w *producerWorker) send(batch []outgoing) (uint64, error) {
	records := make([]record.Record, len(batch))
	for i, item := range batch {
		records[i] = item.record.encodable()
	}
	w.sequence++
	data, err := record.Encode(w.producerID, w.sequence, records)
	if err != nil {
		return 0, err
	}
	ctx, cancel := context.WithTimeout(w.producer.ctx, w.producer.config.DeliveryTimeout)
	defer cancel()
	response := &wire.ProduceResponse{}
	request := &wire.ProduceRequest{TopicPartition: w.place, Batch: data}
	if _, err := w.producer.client.do(ctx, dataChannel, request, response); err != nil {
		return 0, fmt.Errorf("deliver to %s/%d: %w", w.place.Topic, w.place.Partition, err)
	}
	return response.Offset, nil
}
