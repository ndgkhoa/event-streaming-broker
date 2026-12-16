package cluster

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hashicorp/raft"
	raftboltdb "github.com/hashicorp/raft-boltdb/v2"

	"github.com/ndgkhoa/event-streaming-broker/internal/broker"
	"github.com/ndgkhoa/event-streaming-broker/internal/raftlog"
)

const (
	logCacheEntries     = 512
	snapshotCheckPeriod = time.Second
	dataDirLockTimeout  = time.Second
)

var (
	ErrNotLeader = errors.New("node is not the leader")
	ErrUncertain = errors.New("leadership was lost before the write was confirmed")
	ErrOverload  = errors.New("node could not accept the write in time")
)

type Node struct {
	config    Config
	self      Peer
	broker    *broker.Broker
	log       *raftlog.Store
	stable    *raftboltdb.BoltStore
	transport *raft.NetworkTransport
	raft      *raft.Raft

	term          atomic.Uint64
	snapshottedAt atomic.Int64
	leadership    chan bool
	failed        chan error
	stop          context.CancelFunc
	background    sync.WaitGroup

	requests sync.RWMutex
	closing  bool
}

func Open(config Config) (*Node, error) {
	config.setDefaults()
	self, err := config.self()
	if err != nil {
		return nil, err
	}
	n := &Node{config: config, self: self, leadership: make(chan bool, 16), failed: make(chan error, 1)}
	if err := n.open(); err != nil {
		return nil, errors.Join(err, n.release())
	}
	ctx, cancel := context.WithCancel(context.Background())
	n.stop = cancel
	n.background.Go(func() { n.watchLeadership(ctx) })
	n.background.Go(func() { n.enforceRetention(ctx) })
	n.background.Go(func() { n.limitLogSize(ctx) })
	return n, nil
}

func (n *Node) fail(err error) {
	select {
	case n.failed <- err:
	default:
	}
}

// Failed delivers the error after which the node must exit.
func (n *Node) Failed() <-chan error { return n.failed }

func (n *Node) Broker() *broker.Broker { return n.broker }

func (n *Node) Self() Peer { return n.self }

func (n *Node) Peers() []Peer { return n.config.Peers }

type Status struct {
	State        string
	Term         uint64
	CommitIndex  uint64
	AppliedIndex uint64
	LastContact  time.Time
	LogBytes     int64
}

func (n *Node) Status() Status {
	return Status{
		State: n.raft.State().String(), Term: n.raft.CurrentTerm(), CommitIndex: n.raft.CommitIndex(),
		AppliedIndex: n.raft.AppliedIndex(), LastContact: n.raft.LastContact(), LogBytes: n.log.Bytes(),
	}
}

func (n *Node) Ready() error {
	if err := errors.Join(n.broker.Err(), n.log.Err()); err != nil {
		return err
	}
	if _, ok := n.Leader(); !ok {
		return errors.New("no known leader")
	}
	return nil
}

func (n *Node) Snapshot() error {
	return n.await(func() raft.Future { return n.raft.Snapshot() })
}

func (n *Node) StepDown() error {
	if n.raft.State() != raft.Leader || len(n.config.Peers) == 1 {
		return nil
	}
	return n.raft.LeadershipTransfer().Error()
}

// await exists because Raft never answers a request that is still queued when it shuts down.
func (n *Node) await(request func() raft.Future) error {
	n.requests.RLock()
	defer n.requests.RUnlock()
	if n.closing {
		return raft.ErrRaftShutdown
	}
	return request().Error()
}

func (n *Node) refuseRequests() {
	n.requests.Lock()
	defer n.requests.Unlock()
	n.closing = true
}

func (n *Node) Close() error {
	if err := n.StepDown(); err != nil {
		n.config.Logger.Warn("leadership transfer failed", "error", err)
	}
	n.stop()
	n.refuseRequests()
	err := n.raft.Shutdown().Error()
	n.background.Wait()
	n.term.Store(0)
	return errors.Join(err, n.release())
}

func (n *Node) release() error {
	var errs []error
	if n.transport != nil {
		n.transport.CloseStreams()
		errs = append(errs, n.transport.Close())
	}
	if n.broker != nil {
		errs = append(errs, n.broker.Close())
	}
	if n.log != nil {
		errs = append(errs, n.log.Close())
	}
	if n.stable != nil {
		errs = append(errs, n.stable.Close())
	}
	return errors.Join(errs...)
}
