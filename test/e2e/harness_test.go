package e2e

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"testing"
	"time"

	"go.uber.org/goleak"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ndgkhoa/event-streaming-broker/client"
	"github.com/ndgkhoa/event-streaming-broker/internal/cluster"
	"github.com/ndgkhoa/event-streaming-broker/internal/cluster/clustertest"
	"github.com/ndgkhoa/event-streaming-broker/internal/server"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

type harness struct {
	*clustertest.Cluster
	t       *testing.T
	servers map[string]*server.Server
	serving map[string]chan struct{}
	config  server.Config
}

func start(t *testing.T, size int, adjust func(*cluster.Config)) *harness {
	t.Helper()
	config := server.DefaultConfig()
	if os.Getenv("BROKER_TEST_LOG") != "" {
		config.Logger = slog.New(slog.NewTextHandler(os.Stderr, nil))
	}
	h := &harness{Cluster: clustertest.New(t, size, adjust), t: t, servers: map[string]*server.Server{}, serving: map[string]chan struct{}{}, config: config}
	for id := range h.Nodes {
		h.serve(id)
	}
	t.Cleanup(func() {
		for id := range h.servers {
			h.stopServer(id)
		}
	})
	return h
}

func (h *harness) serve(id string) {
	h.t.Helper()
	h.serveAt(id, h.Nodes[id].Self().ClientAddr)
}

func (h *harness) serveAt(id, address string) {
	h.t.Helper()
	node := h.Nodes[id]
	listener, err := server.Listen(address, nil)
	require.NoError(h.t, err)
	s := server.New(node, h.config)
	h.servers[id] = s
	stopped := make(chan struct{})
	h.serving[id] = stopped
	go func() {
		defer close(stopped)
		_ = s.Serve(listener)
	}()
}

func (h *harness) stopServer(id string) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	assert.NoError(h.t, h.servers[id].Shutdown(ctx), "shutdown %s", id)
	<-h.serving[id]
	delete(h.servers, id)
}

func (h *harness) stopNode(id string) {
	h.stopServer(id)
	h.Stop(id)
}

func (h *harness) startNode(id string) {
	h.Start(id)
	h.serve(id)
}

func (h *harness) client() *client.Client {
	h.t.Helper()
	var config client.Config
	for _, peer := range h.Peers {
		config.Addresses = append(config.Addresses, peer.ClientAddr)
	}
	config.RequestTimeout = 3 * time.Second
	c, err := client.New(config)
	require.NoError(h.t, err)
	h.t.Cleanup(func() { _ = c.Close() })
	return c
}

func within(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func value(i int) []byte { return fmt.Appendf(nil, "message-%05d", i) }

func readPartition(t *testing.T, c *client.Client, topic string, partition uint32) []client.Message {
	t.Helper()
	ctx := within(t)
	offset, end, err := c.Offsets(ctx, topic, partition)
	require.NoError(t, err)
	var all []client.Message
	for offset < end {
		messages, err := c.Fetch(ctx, topic, partition, offset, client.FetchOptions{MaxBytes: 1 << 20})
		require.NoError(t, err)
		all = append(all, messages...)
		offset = messages[len(messages)-1].Offset + 1
	}
	return all
}

func short(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)
	return ctx
}
