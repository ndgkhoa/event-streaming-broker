package client

import (
	"context"
	"errors"
	"log/slog"
	"maps"
	"sync"
	"time"

	"github.com/ndgkhoa/event-streaming-broker/internal/wire"
)

// StartPosition is where a group starts reading when it has no usable committed offset.
type StartPosition int

const (
	// StartEarliest reads from the oldest stored message.
	StartEarliest StartPosition = iota
	// StartLatest reads only messages that arrive from now on.
	StartLatest
)

// ConsumerConfig configures a Consumer. Group and Topics are required.
type ConsumerConfig struct {
	// Group shares the partitions of its topics between its members.
	Group  string
	Topics []string
	// SessionTimeout is how long a silent member keeps its partitions, from 1s to 5m. Default 10s.
	SessionTimeout time.Duration
	// Start applies without a committed offset, or when that offset was removed. Default StartEarliest.
	Start StartPosition
	// Fetch limits each read from a partition. Default 1 MiB and 5s.
	Fetch FetchOptions
	// Logger receives rebalances and temporary failures. Default: no logs.
	Logger *slog.Logger
}

type delivery struct {
	generation uint64
	messages   []Message
}

// Consumer is a member of a consumer group. Create it with Client.NewConsumer.
type Consumer struct {
	client     *Client
	config     ConsumerConfig
	deliveries chan delivery
	ctx        context.Context
	cancel     context.CancelFunc
	done       chan struct{}
	failure    error

	mu         sync.Mutex
	member     string
	generation uint64
	positions  map[wire.TopicPartition]uint64
}

// NewConsumer returns a group member that joins the group in the background.
func (c *Client) NewConsumer(config ConsumerConfig) (*Consumer, error) {
	if config.Group == "" || len(config.Topics) == 0 {
		return nil, errors.New("broker: a consumer needs a group and at least one topic")
	}
	if config.SessionTimeout <= 0 {
		config.SessionTimeout = 10 * time.Second
	}
	if config.Fetch.MaxBytes == 0 {
		config.Fetch.MaxBytes = 1 << 20
	}
	if config.Fetch.MaxWait <= 0 {
		config.Fetch.MaxWait = 5 * time.Second
	}
	if config.Logger == nil {
		config.Logger = slog.New(slog.DiscardHandler)
	}
	ctx, cancel := context.WithCancel(context.Background())
	consumer := &Consumer{
		client: c, config: config, deliveries: make(chan delivery), ctx: ctx, cancel: cancel,
		done: make(chan struct{}), positions: map[wire.TopicPartition]uint64{},
	}
	go consumer.run()
	return consumer, nil
}

// Poll waits for the next messages, which all come from one partition.
func (c *Consumer) Poll(ctx context.Context) ([]Message, error) {
	for {
		select {
		case d := <-c.deliveries:
			if c.accept(d) {
				return d.messages, nil
			}
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-c.done:
			return nil, c.failure
		}
	}
}

func (c *Consumer) accept(d delivery) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if d.generation != c.generation {
		return false
	}
	last := d.messages[len(d.messages)-1]
	c.positions[wire.TopicPartition{Topic: last.Topic, Partition: last.Partition}] = last.Offset + 1
	return true
}

// Commit stores the positions after the messages returned by Poll so far.
func (c *Consumer) Commit(ctx context.Context) error {
	c.mu.Lock()
	positions := maps.Clone(c.positions)
	request := &wire.CommitOffsetsRequest{Group: c.config.Group, Member: c.member, Generation: c.generation}
	c.mu.Unlock()
	if len(positions) == 0 {
		return nil
	}
	for place, offset := range positions {
		request.Offsets = append(request.Offsets, wire.CommittedOffset{TopicPartition: place, Offset: offset})
	}
	_, err := c.client.do(ctx, controlChannel, request, &wire.Empty{})
	if errors.Is(err, errUnknownMember) {
		return ErrRebalanced
	}
	if err != nil {
		return err
	}
	c.forgetCommitted(request.Generation, positions)
	return nil
}

func (c *Consumer) forgetCommitted(generation uint64, committed map[wire.TopicPartition]uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if generation != c.generation {
		return
	}
	maps.DeleteFunc(c.positions, func(place wire.TopicPartition, offset uint64) bool {
		done, ok := committed[place]
		return ok && done == offset
	})
}

// Close leaves the group without committing.
func (c *Consumer) Close(ctx context.Context) error {
	c.cancel()
	<-c.done
	c.mu.Lock()
	member := c.member
	c.mu.Unlock()
	if member == "" {
		return nil
	}
	_, err := c.client.do(ctx, controlChannel, &wire.LeaveGroupRequest{Group: c.config.Group, Member: member}, &wire.Empty{})
	if errors.Is(err, errUnknownMember) {
		return nil
	}
	return err
}
