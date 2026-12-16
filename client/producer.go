package client

import (
	"context"
	"errors"
	"hash/fnv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ndgkhoa/event-streaming-broker/internal/wire"
)

const (
	recordOverhead = 32
	headerOverhead = 16
	batchOverhead  = 64
)

// ErrRecordTooLarge means the record does not fit in ProducerConfig.MaxBatchBytes.
var ErrRecordTooLarge = errors.New("broker: record exceeds the batch size limit")

// ProducerConfig configures a Producer. The zero value works.
type ProducerConfig struct {
	// MaxBatchBytes must not exceed the broker's limit. Both default to 1 MiB.
	MaxBatchBytes int
	// Linger waits for more messages to fill a batch. Default 0: send at once.
	Linger time.Duration
	// DeliveryTimeout limits sending one batch, including retries. Default 1m.
	DeliveryTimeout time.Duration
	// BufferedRecords is the queue size per partition. Send blocks when it is full. Default 4096.
	BufferedRecords int
}

// Ack is the pending result of a Send.
type Ack struct {
	done      chan struct{}
	partition uint32
	offset    uint64
	err       error
}

// Wait returns the position of the message once a majority of nodes has saved it.
func (a *Ack) Wait(ctx context.Context) (partition uint32, offset uint64, err error) {
	select {
	case <-a.done:
		return a.partition, a.offset, a.err
	case <-ctx.Done():
		return 0, 0, ctx.Err()
	}
}

func (a *Ack) complete(partition uint32, offset uint64, err error) {
	a.partition, a.offset, a.err = partition, offset, err
	close(a.done)
}

type outgoing struct {
	record Record
	size   int
	ack    *Ack
}

// Producer sends messages in batches. Create it with Client.NewProducer.
type Producer struct {
	client *Client
	config ProducerConfig
	ctx    context.Context
	cancel context.CancelFunc
	turn   atomic.Uint32
	active sync.WaitGroup

	mu         sync.Mutex
	partitions map[string]uint32
	workers    map[wire.TopicPartition]*producerWorker
	closed     bool
}

// NewProducer returns a producer that batches messages and retries them without storing duplicates.
func (c *Client) NewProducer(config ProducerConfig) *Producer {
	if config.MaxBatchBytes <= 0 {
		config.MaxBatchBytes = 1 << 20
	}
	if config.Linger < 0 {
		config.Linger = 0
	}
	if config.DeliveryTimeout <= 0 {
		config.DeliveryTimeout = time.Minute
	}
	if config.BufferedRecords <= 0 {
		config.BufferedRecords = 4096
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &Producer{
		client: c, config: config, ctx: ctx, cancel: cancel,
		partitions: map[string]uint32{}, workers: map[wire.TopicPartition]*producerWorker{},
	}
}

// Send queues a message. Messages with the same key go to the same partition.
func (p *Producer) Send(ctx context.Context, topic string, r Record) (*Ack, error) {
	count, err := p.partitionCount(ctx, topic)
	if err != nil {
		return nil, err
	}
	partition := p.turn.Add(1) % count
	if r.Key != nil {
		hash := fnv.New32a()
		_, _ = hash.Write(r.Key)
		partition = hash.Sum32() % count
	}
	return p.SendTo(ctx, topic, partition, r)
}

// SendTo queues a message for the given partition and ignores its key.
func (p *Producer) SendTo(ctx context.Context, topic string, partition uint32, r Record) (*Ack, error) {
	item := outgoing{record: r, size: recordSize(r), ack: &Ack{done: make(chan struct{})}}
	if item.size+batchOverhead > p.config.MaxBatchBytes {
		return nil, ErrRecordTooLarge
	}
	if item.record.Timestamp == 0 {
		item.record.Timestamp = time.Now().UnixMilli()
	}
	worker, err := p.worker(wire.TopicPartition{Topic: topic, Partition: partition})
	if err != nil {
		return nil, err
	}
	if err := worker.enqueue(ctx, item); err != nil {
		return nil, err
	}
	return item.ack, nil
}

func recordSize(r Record) int {
	size := recordOverhead + len(r.Key) + len(r.Value)
	for _, h := range r.Headers {
		size += headerOverhead + len(h.Key) + len(h.Value)
	}
	return size
}

func (p *Producer) worker(place wire.TopicPartition) (*producerWorker, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil, ErrClosed
	}
	worker := p.workers[place]
	if worker == nil {
		worker = &producerWorker{producer: p, place: place, queue: make(chan outgoing, p.config.BufferedRecords)}
		worker.renewIdentity()
		p.workers[place] = worker
		p.active.Go(worker.run)
	}
	return worker, nil
}

func (p *Producer) partitionCount(ctx context.Context, topic string) (uint32, error) {
	p.mu.Lock()
	count := p.partitions[topic]
	p.mu.Unlock()
	if count > 0 {
		return count, nil
	}
	topics, err := p.client.Topics(ctx)
	if err != nil {
		return 0, err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, t := range topics {
		p.partitions[t.Name] = t.Partitions
	}
	if p.partitions[topic] == 0 {
		return 0, ErrUnknownTopic
	}
	return p.partitions[topic], nil
}

func (p *Producer) forgetTopic(topic string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	delete(p.partitions, topic)
}

// Close sends what is queued and waits for it until ctx ends.
func (p *Producer) Close(ctx context.Context) error {
	p.mu.Lock()
	p.closed = true
	p.mu.Unlock()
	done := make(chan struct{})
	go func() {
		for _, worker := range p.workers {
			worker.stop()
		}
		p.active.Wait()
		close(done)
	}()
	defer p.cancel()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		p.cancel()
		<-done
		return ctx.Err()
	}
}
