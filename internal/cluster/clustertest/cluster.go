package clustertest

import (
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ndgkhoa/event-streaming-broker/internal/cluster"
)

const (
	electionTimeout = 200 * time.Millisecond
	waitTimeout     = 20 * time.Second
)

type Cluster struct {
	T       testing.TB
	Network *Network
	Nodes   map[string]*cluster.Node
	Peers   []cluster.Peer
	dir     string
	adjust  func(*cluster.Config)
}

func New(t testing.TB, size int, adjust func(*cluster.Config)) *Cluster {
	t.Helper()
	c := &Cluster{T: t, Network: NewNetwork(), Nodes: map[string]*cluster.Node{}, dir: t.TempDir(), adjust: adjust}
	for i := range size {
		c.Peers = append(c.Peers, cluster.Peer{
			ID: "n" + strconv.Itoa(i+1), RaftAddr: FreeAddress(t), ClientAddr: FreeAddress(t),
		})
	}
	for _, peer := range c.Peers {
		c.Start(peer.ID)
	}
	t.Cleanup(func() {
		c.Network.Heal()
		for id := range c.Nodes {
			c.Stop(id)
		}
	})
	return c
}

func (c *Cluster) Dir(id string) string { return filepath.Join(c.dir, id) }

func (c *Cluster) Start(id string) *cluster.Node {
	c.T.Helper()
	config := cluster.Config{
		NodeID: id, DataDir: c.Dir(id), Peers: c.Peers, ElectionTimeout: electionTimeout,
		TransportTimeout: time.Second, Logger: slog.New(slog.DiscardHandler),
	}
	if os.Getenv("BROKER_TEST_LOG") != "" {
		config.Logger = slog.New(slog.NewTextHandler(os.Stderr, nil)).With("node", id)
	}
	if c.adjust != nil {
		c.adjust(&config)
	}
	for _, peer := range c.Peers {
		if peer.ID == id && config.RaftBind == "" {
			config.Stream = c.Network.Listen(c.T, id, peer.RaftAddr)
		}
	}
	node, err := cluster.Open(config)
	require.NoError(c.T, err, "start %s", id)
	c.Nodes[id] = node
	return node
}

func (c *Cluster) Stop(id string) {
	c.T.Helper()
	node := c.Nodes[id]
	delete(c.Nodes, id)
	assert.NoError(c.T, node.Close(), "stop %s", id)
}

func (c *Cluster) Leader(except ...string) *cluster.Node {
	c.T.Helper()
	var leader *cluster.Node
	Eventually(c.T, "a serving leader", func() bool {
		for id, node := range c.Nodes {
			if _, ok := node.ServingTerm(); ok && (len(except) == 0 || except[0] != id) {
				leader = node
				return true
			}
		}
		return false
	})
	return leader
}

func Within(t testing.TB, timeout time.Duration) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), timeout)
	t.Cleanup(cancel)
	return ctx
}

// Eventually waits for condition on the test goroutine, so it may make assertions.
func Eventually(t testing.TB, what string, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(waitTimeout)
	for !condition() {
		if time.Now().After(deadline) {
			require.Fail(t, "timed out waiting for "+what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}
