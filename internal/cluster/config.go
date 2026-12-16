package cluster

import (
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/hashicorp/raft"

	"github.com/ndgkhoa/event-streaming-broker/internal/storage"
)

type Peer struct {
	ID         string
	RaftAddr   string
	ClientAddr string
}

type Config struct {
	NodeID   string
	DataDir  string
	Peers    []Peer
	RaftBind string

	ServerTLS *tls.Config
	ClientTLS *tls.Config
	Stream    raft.StreamLayer

	SegmentBytes      int64
	Retention         storage.Retention
	RetentionInterval time.Duration

	ElectionTimeout   time.Duration
	ProposeTimeout    time.Duration
	SnapshotInterval  time.Duration
	SnapshotEntries   uint64
	SnapshotLogBytes  int64
	TrailingEntries   uint64
	TransportTimeout  time.Duration
	TransportPoolSize int

	Logger *slog.Logger
}

func (c *Config) setDefaults() {
	setDefault(&c.ElectionTimeout, time.Second)
	setDefault(&c.ProposeTimeout, 5*time.Second)
	setDefault(&c.RetentionInterval, time.Minute)
	setDefault(&c.SnapshotInterval, 30*time.Second)
	setDefault(&c.SnapshotEntries, 8192)
	setDefault(&c.SnapshotLogBytes, 512<<20)
	setDefault(&c.TrailingEntries, 4096)
	setDefault(&c.TransportTimeout, 10*time.Second)
	setDefault(&c.TransportPoolSize, 3)
	if c.Logger == nil {
		c.Logger = slog.New(slog.DiscardHandler)
	}
}

func setDefault[T comparable](target *T, value T) {
	var zero T
	if *target == zero {
		*target = value
	}
}

func (c *Config) self() (Peer, error) {
	if c.DataDir == "" {
		return Peer{}, errors.New("cluster: data directory is required")
	}
	seen := map[string]bool{}
	var self *Peer
	for i, peer := range c.Peers {
		if peer.ID == "" || peer.RaftAddr == "" || peer.ClientAddr == "" {
			return Peer{}, fmt.Errorf("cluster: peer %d needs an id, a raft address and a client address", i)
		}
		if seen[peer.ID] {
			return Peer{}, fmt.Errorf("cluster: duplicate peer %q", peer.ID)
		}
		seen[peer.ID] = true
		if peer.ID == c.NodeID {
			self = &c.Peers[i]
		}
	}
	if self == nil {
		return Peer{}, fmt.Errorf("cluster: node %q is not in the peer list", c.NodeID)
	}
	return *self, nil
}

func (c *Config) raftConfig() *raft.Config {
	config := raft.DefaultConfig()
	config.LocalID = raft.ServerID(c.NodeID)
	config.HeartbeatTimeout = c.ElectionTimeout
	config.ElectionTimeout = c.ElectionTimeout
	config.LeaderLeaseTimeout = c.ElectionTimeout / 2
	config.CommitTimeout = min(config.CommitTimeout, c.ElectionTimeout/10)
	config.SnapshotInterval = c.SnapshotInterval
	config.SnapshotThreshold = c.SnapshotEntries
	config.TrailingLogs = c.TrailingEntries
	config.BatchApplyCh = true
	config.NoSnapshotRestoreOnStart = true
	config.Logger = newRaftLogger(c.Logger)
	return config
}

func (c *Config) bootstrap() raft.Configuration {
	var configuration raft.Configuration
	for _, peer := range c.Peers {
		configuration.Servers = append(configuration.Servers, raft.Server{
			ID: raft.ServerID(peer.ID), Address: raft.ServerAddress(peer.RaftAddr),
		})
	}
	return configuration
}
