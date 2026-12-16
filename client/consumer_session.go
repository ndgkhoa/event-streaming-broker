package client

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/ndgkhoa/event-streaming-broker/internal/wire"
)

func (c *Consumer) run() {
	defer close(c.done)
	c.failure = ErrClosed
	for c.ctx.Err() == nil {
		if err := c.participate(); err != nil && c.ctx.Err() == nil {
			if permanent(err) {
				c.failure = fmt.Errorf("join group %s: %w", c.config.Group, err)
				return
			}
			c.config.Logger.Info("rejoining consumer group", "group", c.config.Group, "reason", err)
			if !errors.Is(err, ErrRebalanced) && !errors.Is(err, errUnknownMember) {
				_ = sleep(c.ctx, maxBackoff)
			}
		}
	}
}

func permanent(err error) bool {
	if errors.Is(err, ErrClosed) {
		return true
	}
	failure, ok := errors.AsType[*wire.Error](err)
	return ok && (failure.Code == wire.CodeInvalidRequest || failure.Code == wire.CodeUnsupported)
}

func (c *Consumer) participate() error {
	c.mu.Lock()
	member := c.member
	c.mu.Unlock()
	joined := &wire.JoinGroupResponse{}
	_, err := c.client.do(c.ctx, controlChannel, &wire.JoinGroupRequest{
		Group: c.config.Group, Member: member, Topics: c.config.Topics, SessionTimeout: c.config.SessionTimeout,
	}, joined)
	if err != nil {
		return err
	}
	c.mu.Lock()
	c.member, c.generation = joined.Member, joined.Generation
	clear(c.positions)
	c.mu.Unlock()

	ctx, cancel := context.WithCancel(c.ctx)
	var fetchers sync.WaitGroup
	defer fetchers.Wait()
	defer cancel()
	failures := make(chan error, 1)
	if len(joined.Partitions) > 0 {
		fetchers.Go(func() {
			if err := c.startFetchers(ctx, &fetchers, joined); err != nil {
				failures <- err
			}
		})
	}
	return c.keepAlive(ctx, joined, failures)
}

func (c *Consumer) keepAlive(ctx context.Context, joined *wire.JoinGroupResponse, failures <-chan error) error {
	ticker := time.NewTicker(c.config.SessionTimeout / 4)
	defer ticker.Stop()
	request := &wire.HeartbeatRequest{Group: c.config.Group, Member: joined.Member, Generation: joined.Generation}
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case err := <-failures:
			return err
		case <-ticker.C:
			if _, err := c.client.do(ctx, controlChannel, request, &wire.Empty{}); err != nil {
				return err
			}
		}
	}
}

func (c *Consumer) startFetchers(ctx context.Context, fetchers *sync.WaitGroup, joined *wire.JoinGroupResponse) error {
	offsets := &wire.FetchOffsetsResponse{}
	request := &wire.FetchOffsetsRequest{Group: c.config.Group, Partitions: joined.Partitions}
	if _, err := c.client.do(ctx, controlChannel, request, offsets); err != nil {
		return err
	}
	if len(offsets.Offsets) != len(joined.Partitions) {
		return errors.New("broker: server returned an unexpected number of offsets")
	}
	for i, place := range joined.Partitions {
		offset := offsets.Offsets[i].Offset
		if !offsets.Offsets[i].Committed {
			var err error
			if offset, err = c.startOffset(ctx, place); err != nil {
				return err
			}
		}
		fetchers.Go(func() { c.fetch(ctx, joined.Generation, place, offset) })
	}
	return nil
}

func (c *Consumer) startOffset(ctx context.Context, place wire.TopicPartition) (uint64, error) {
	start, end, err := c.client.Offsets(ctx, place.Topic, place.Partition)
	if c.config.Start == StartLatest {
		return end, err
	}
	return start, err
}

func (c *Consumer) fetch(ctx context.Context, generation uint64, place wire.TopicPartition, offset uint64) {
	for ctx.Err() == nil {
		messages, err := c.client.Fetch(ctx, place.Topic, place.Partition, offset, c.config.Fetch)
		if errors.Is(err, ErrOffsetOutOfRange) {
			c.config.Logger.Warn("offset is no longer available",
				"topic", place.Topic, "partition", place.Partition, "offset", offset)
			if reset, resetErr := c.startOffset(ctx, place); resetErr == nil {
				offset = reset
				continue
			}
		}
		if err != nil {
			if ctx.Err() == nil {
				c.config.Logger.Warn("fetch failed", "topic", place.Topic, "partition", place.Partition, "error", err)
				_ = sleep(ctx, maxBackoff)
			}
			continue
		}
		if len(messages) == 0 {
			continue
		}
		select {
		case c.deliveries <- delivery{generation: generation, messages: messages}:
			offset = messages[len(messages)-1].Offset + 1
		case <-ctx.Done():
		}
	}
}
