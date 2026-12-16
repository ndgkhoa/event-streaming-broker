package clustertest

import (
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	"github.com/stretchr/testify/require"
)

var errPartitioned = errors.New("clustertest: network is partitioned")

type link struct {
	from, to string
}

type Network struct {
	mu       sync.Mutex
	owners   map[string]string
	isolated map[string]bool
	open     map[net.Conn]link
}

func NewNetwork() *Network {
	return &Network{owners: map[string]string{}, isolated: map[string]bool{}, open: map[net.Conn]link{}}
}

func (n *Network) Isolate(id string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.isolated[id] = true
	for conn, l := range n.open {
		if l.from == id || l.to == id {
			_ = conn.Close()
			delete(n.open, conn)
		}
	}
}

func (n *Network) Heal() {
	n.mu.Lock()
	defer n.mu.Unlock()
	clear(n.isolated)
}

type stream struct {
	net.Listener
	network *Network
	id      string
}

func (n *Network) Listen(t testing.TB, id, address string) raft.StreamLayer {
	t.Helper()
	listener, err := net.Listen("tcp", address)
	require.NoError(t, err)
	n.mu.Lock()
	defer n.mu.Unlock()
	n.owners[listener.Addr().String()] = id
	return &stream{Listener: listener, network: n, id: id}
}

func (s *stream) Dial(address raft.ServerAddress, timeout time.Duration) (net.Conn, error) {
	n := s.network
	n.mu.Lock()
	target := n.owners[string(address)]
	blocked := n.isolated[s.id] || n.isolated[target]
	n.mu.Unlock()
	if blocked {
		return nil, errPartitioned
	}
	conn, err := net.DialTimeout("tcp", string(address), timeout)
	if err != nil {
		return nil, err
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.isolated[s.id] || n.isolated[target] {
		return nil, errors.Join(errPartitioned, conn.Close())
	}
	n.open[conn] = link{from: s.id, to: target}
	return conn, nil
}

func FreeAddress(t testing.TB) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer listener.Close()
	return listener.Addr().String()
}
