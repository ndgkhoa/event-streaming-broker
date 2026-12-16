package e2e

import (
	"context"
	"encoding/binary"
	"io"
	"net"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/ndgkhoa/event-streaming-broker/client"
)

func TestStalledRequestDoesNotHoldMemory(t *testing.T) {
	h := start(t, 1, nil)
	h.stopServer("n1")
	h.config.ReadTimeout = 300 * time.Millisecond
	h.serve("n1")
	conn, err := net.Dial("tcp", h.Peers[0].ClientAddr)
	require.NoError(t, err)
	defer conn.Close()
	_, err = conn.Write(binary.BigEndian.AppendUint32(nil, 1<<20))
	require.NoError(t, err)
	require.NoError(t, conn.SetReadDeadline(time.Now().Add(5*time.Second)))
	_, err = conn.Read(make([]byte, 1))
	require.ErrorIs(t, err, io.EOF, "connection was not closed")
}

func TestConnectionLimit(t *testing.T) {
	h := start(t, 1, nil)
	h.stopServer("n1")
	h.config.MaxConnections = 1
	h.serve("n1")
	first, second := h.client(), h.client()
	_, err := first.Topics(within(t))
	require.NoError(t, err)
	conn, err := net.Dial("tcp", h.Peers[0].ClientAddr)
	require.NoError(t, err)
	defer conn.Close()
	require.NoError(t, conn.SetReadDeadline(time.Now().Add(5*time.Second)))
	_, err = conn.Read(make([]byte, 1))
	require.Error(t, err, "connection over the limit was accepted")
	require.NotErrorIs(t, err, os.ErrDeadlineExceeded)
	require.NoError(t, first.Close())
	_, err = second.Topics(within(t))
	require.NoError(t, err, "connection slot was not freed")
}

func TestConsumerReportsPermanentErrors(t *testing.T) {
	h := start(t, 1, nil)
	t.Run("rejected settings", func(t *testing.T) {
		consumer, err := h.client().NewConsumer(client.ConsumerConfig{
			Group: "g", Topics: []string{"orders"}, SessionTimeout: time.Millisecond,
		})
		require.NoError(t, err)
		defer consumer.Close(within(t))
		_, err = consumer.Poll(short(t))
		require.Error(t, err)
		require.NotErrorIs(t, err, context.DeadlineExceeded)
	})
	t.Run("closed client", func(t *testing.T) {
		c := h.client()
		consumer, err := c.NewConsumer(client.ConsumerConfig{Group: "g", Topics: []string{"orders"}})
		require.NoError(t, err)
		defer consumer.Close(within(t))
		require.NoError(t, c.Close())
		_, err = consumer.Poll(short(t))
		require.ErrorIs(t, err, client.ErrClosed)
	})
}
