package e2e

import (
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/ndgkhoa/event-streaming-broker/client"
	"github.com/ndgkhoa/event-streaming-broker/internal/cluster/clustertest"
)

func send(t *testing.T, ctx context.Context, c *client.Client, from, count int) {
	t.Helper()
	producer := c.NewProducer(client.ProducerConfig{})
	for i := from; i < from+count; i++ {
		_, err := producer.Send(ctx, "orders", client.Record{Value: value(i)})
		require.NoError(t, err)
	}
	require.NoError(t, producer.Close(ctx))
}

func consumer(t *testing.T, c *client.Client) *client.Consumer {
	t.Helper()
	consumer, err := c.NewConsumer(client.ConsumerConfig{
		Group: "workers", Topics: []string{"orders"}, SessionTimeout: 2 * time.Second,
		Fetch: client.FetchOptions{MaxWait: 500 * time.Millisecond},
	})
	require.NoError(t, err)
	return consumer
}

func TestProduceAndFetch(t *testing.T) {
	h := start(t, 1, nil)
	c, ctx := h.client(), clustertest.Within(t, testTimeout)
	require.NoError(t, c.CreateTopic(ctx, "orders", 3))
	require.ErrorIs(t, c.CreateTopic(ctx, "orders", 3), client.ErrTopicExists)

	producer := c.NewProducer(client.ProducerConfig{Linger: 2 * time.Millisecond})
	const total = 1000
	partitions := map[string]uint32{}
	acks := make([]*client.Ack, total)
	for i := range total {
		ack, err := producer.Send(ctx, "orders", client.Record{Key: value(i % 10), Value: value(i)})
		require.NoError(t, err)
		acks[i] = ack
	}

	for i, ack := range acks {
		partition, _, err := ack.Wait(ctx)
		require.NoError(t, err)
		key := string(value(i % 10))
		if previous, ok := partitions[key]; ok {
			require.Equal(t, previous, partition, "key %s moved to another partition", key)
		}
		partitions[key] = partition
	}
	require.NoError(t, producer.Close(ctx))

	count, last := 0, map[string]string{}
	for partition := range uint32(3) {
		for _, m := range readPartition(t, c, "orders", partition) {
			require.Less(t, last[string(m.Key)], string(m.Value), "key %s is out of order", m.Key)
			last[string(m.Key)] = string(m.Value)
			count++
		}
	}
	require.Equal(t, total, count)
}

func TestFetchWaitsForNewMessages(t *testing.T) {
	h := start(t, 1, nil)
	c, ctx := h.client(), clustertest.Within(t, testTimeout)
	require.NoError(t, c.CreateTopic(ctx, "orders", 1))

	type fetched struct {
		messages []client.Message
		err      error
	}
	result := make(chan fetched, 1)
	go func() {
		messages, err := c.Fetch(ctx, "orders", 0, 0, client.FetchOptions{MaxBytes: 100, MaxWait: 20 * time.Second})
		result <- fetched{messages: messages, err: err}
	}()

	time.Sleep(100 * time.Millisecond)
	producer := c.NewProducer(client.ProducerConfig{})
	_, err := producer.Send(ctx, "orders", client.Record{Value: []byte("late")})
	require.NoError(t, err)

	select {
	case got := <-result:
		require.NoError(t, got.err)
		require.Len(t, got.messages, 1)
		require.Equal(t, "late", string(got.messages[0].Value))
	case <-time.After(5 * time.Second):
		require.Fail(t, "waiting fetch was not woken")
	}
	require.NoError(t, producer.Close(ctx))
}

func TestConsumerGroupResumesFromCommit(t *testing.T) {
	h := start(t, 3, nil)
	c, ctx := h.client(), clustertest.Within(t, testTimeout)
	require.NoError(t, c.CreateTopic(ctx, "orders", 4))
	const total = 400
	send(t, ctx, c, 0, total)

	seen := map[string]int{}
	first := consumer(t, c)
	for len(seen) < total/2 {
		messages, err := first.Poll(ctx)
		require.NoError(t, err)
		for _, m := range messages {
			seen[string(m.Value)]++
		}
		require.NoError(t, first.Commit(ctx))
	}
	require.NoError(t, first.Close(ctx))

	leader := h.Leader().Self().ID
	h.stopNode(leader)
	second := consumer(t, c)
	for len(seen) < total {
		messages, err := second.Poll(ctx)
		require.NoError(t, err, "after %d messages", len(seen))
		for _, m := range messages {
			seen[string(m.Value)]++
		}
	}
	require.NoError(t, second.Close(ctx))

	for message, times := range seen {
		require.Equal(t, 1, times, "deliveries of %s", message)
	}
}

func TestConsumersShareAndTakeOver(t *testing.T) {
	h := start(t, 1, nil)
	c, ctx := h.client(), clustertest.Within(t, testTimeout)
	require.NoError(t, c.CreateTopic(ctx, "orders", 4))
	abandoned := h.client()
	first, second := consumer(t, c), consumer(t, abandoned)
	owned := func(target *client.Consumer) map[uint32]bool {
		partitions := map[uint32]bool{}
		pollCtx, cancel := context.WithTimeout(ctx, 700*time.Millisecond)
		defer cancel()
		for {
			messages, err := target.Poll(pollCtx)
			if err != nil {
				return partitions
			}
			partitions[messages[0].Partition] = true
		}
	}
	clustertest.Eventually(t, "both consumers to own two partitions", func() bool {
		send(t, ctx, c, 0, 40)
		return len(owned(first)) == 2 && len(owned(second)) == 2
	})

	require.NoError(t, abandoned.Close())
	clustertest.Eventually(t, "the survivor to own every partition", func() bool {
		send(t, ctx, c, 0, 40)
		return len(owned(first)) == 4
	})

	for _, target := range []*client.Consumer{first, second} {
		if err := target.Close(ctx); !errors.Is(err, client.ErrClosed) {
			require.NoError(t, err)
		}
	}
}

func TestProducerSurvivesFailover(t *testing.T) {
	h := start(t, 3, nil)
	c, ctx := h.client(), clustertest.Within(t, testTimeout)
	require.NoError(t, c.CreateTopic(ctx, "orders", 1))
	producer := c.NewProducer(client.ProducerConfig{})
	const total = 600
	for i := range total {
		ack, err := producer.Send(ctx, "orders", client.Record{Value: value(i)})
		require.NoError(t, err)
		if i%200 == 100 {
			leader := h.Leader().Self().ID
			h.stopNode(leader)
			_, _, err = ack.Wait(ctx)
			require.NoError(t, err)
			h.startNode(leader)
		}
	}
	require.NoError(t, producer.Close(ctx))

	messages := readPartition(t, c, "orders", 0)
	require.Len(t, messages, total)
	for i, m := range messages {
		require.Equal(t, string(value(i)), string(m.Value), "offset %d", i)
	}
}

func TestServerDropsOversizedAndMalformedFrames(t *testing.T) {
	h := start(t, 1, nil)
	tests := []struct {
		name  string
		frame []byte
	}{
		{name: "oversized", frame: []byte{0xff, 0xff, 0xff, 0xff}},
		{name: "too short", frame: []byte{0, 0, 0, 1, 1}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			conn, err := net.Dial("tcp", h.Peers[0].ClientAddr)
			require.NoError(t, err)
			defer conn.Close()
			_, err = conn.Write(test.frame)
			require.NoError(t, err)
			require.NoError(t, conn.SetReadDeadline(time.Now().Add(5*time.Second)))
			_, err = conn.Read(make([]byte, 1))
			require.ErrorIs(t, err, io.EOF, "connection was not closed")
		})
	}
}
