package client

import (
	"context"
	"errors"
	"time"

	"github.com/ndgkhoa/event-streaming-broker/internal/record"
	"github.com/ndgkhoa/event-streaming-broker/internal/wire"
)

// CreateTopic creates a topic with 1 to 1024 partitions. The number cannot be changed later.
func (c *Client) CreateTopic(ctx context.Context, name string, partitions uint32) error {
	request := &wire.CreateTopicRequest{Name: name, Partitions: partitions}
	mayHaveApplied, err := c.do(ctx, controlChannel, request, &wire.Empty{})
	if mayHaveApplied && errors.Is(err, ErrTopicExists) {
		return nil
	}
	return err
}

// DeleteTopic deletes a topic and all its messages.
func (c *Client) DeleteTopic(ctx context.Context, name string) error {
	mayHaveApplied, err := c.do(ctx, controlChannel, &wire.DeleteTopicRequest{Name: name}, &wire.Empty{})
	if mayHaveApplied && errors.Is(err, ErrUnknownTopic) {
		return nil
	}
	return err
}

// Topics lists all topics.
func (c *Client) Topics(ctx context.Context) ([]Topic, error) {
	response := &wire.ListTopicsResponse{}
	_, err := c.do(ctx, controlChannel, &wire.ListTopicsRequest{}, response)
	if err != nil {
		return nil, err
	}
	topics := make([]Topic, len(response.Topics))
	for i, t := range response.Topics {
		topics[i] = Topic(t)
	}
	return topics, nil
}

// Offsets returns the first stored offset and the offset after the last message.
func (c *Client) Offsets(ctx context.Context, topic string, partition uint32) (start, end uint64, err error) {
	request := &wire.ListOffsetsRequest{Topic: topic, Partition: partition}
	response := &wire.ListOffsetsResponse{}
	_, err = c.do(ctx, controlChannel, request, response)
	return response.Start, response.End, err
}

// FetchOptions limits one read. The broker caps MaxBytes at 4 MiB and MaxWait at 30s.
type FetchOptions struct {
	// MaxBytes may be exceeded by one batch, so that a large message can always be read.
	MaxBytes uint32
	// MaxWait is how long to wait when there is no new message.
	MaxWait time.Duration
}

// Fetch reads messages from offset on, waiting up to options.MaxWait for new ones.
func (c *Client) Fetch(ctx context.Context, topic string, partition uint32, offset uint64, options FetchOptions) ([]Message, error) {
	place := wire.TopicPartition{Topic: topic, Partition: partition}
	request := &wire.FetchRequest{TopicPartition: place, Offset: offset, MaxBytes: options.MaxBytes, MaxWait: options.MaxWait}
	response := &wire.FetchResponse{}
	_, err := c.retry(ctx, func() error {
		return c.once(ctx, dataChannel, c.config.RequestTimeout+options.MaxWait, request, response)
	})
	if err != nil {
		return nil, err
	}
	var messages []Message
	for _, fetched := range response.Batches {
		batch, err := record.Decode(fetched.Data)
		if err != nil {
			return nil, err
		}
		for i, r := range batch.Records {
			if position := fetched.Base + uint64(i); position >= offset {
				messages = append(messages, Message{Record: fromDecoded(r), Topic: topic, Partition: partition, Offset: position})
			}
		}
	}
	return messages, nil
}
