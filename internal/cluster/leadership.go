package cluster

import (
	"context"
	"errors"
	"fmt"

	"github.com/hashicorp/raft"

	"github.com/ndgkhoa/event-streaming-broker/internal/broker"
)

// ServingTerm returns the term in which this node serves clients, or false when it does not.
func (n *Node) ServingTerm() (uint64, bool) {
	term := n.term.Load()
	return term, term != 0
}

func (n *Node) Leader() (Peer, bool) {
	_, id := n.raft.LeaderWithID()
	for _, peer := range n.config.Peers {
		if peer.ID == string(id) {
			return peer, true
		}
	}
	return Peer{}, false
}

type command interface {
	Encode() []byte
}

// Propose replicates a command and returns its result once a majority has stored it.
func (n *Node) Propose(c command) (broker.Result, error) {
	if _, ok := n.ServingTerm(); !ok {
		return broker.Result{}, ErrNotLeader
	}
	var future raft.ApplyFuture
	err := n.await(func() raft.Future {
		future = n.raft.Apply(c.Encode(), n.config.ProposeTimeout)
		return future
	})
	if err != nil {
		return broker.Result{}, proposeError(err)
	}
	result, ok := future.Response().(broker.Result)
	if !ok {
		return broker.Result{}, fmt.Errorf("cluster: unexpected response %T", future.Response())
	}
	return result, result.Err
}

func proposeError(err error) error {
	switch {
	case errors.Is(err, raft.ErrNotLeader), errors.Is(err, raft.ErrLeadershipTransferInProgress):
		return ErrNotLeader
	case errors.Is(err, raft.ErrLeadershipLost), errors.Is(err, raft.ErrRaftShutdown),
		errors.Is(err, raft.ErrAbortedByRestore):
		return ErrUncertain
	case errors.Is(err, raft.ErrEnqueueTimeout):
		return ErrOverload
	default:
		return fmt.Errorf("propose: %w", err)
	}
}

// ConfirmLeadership checks with a majority that this node still leads.
func (n *Node) ConfirmLeadership() error {
	if _, ok := n.ServingTerm(); !ok {
		return ErrNotLeader
	}
	if err := n.await(n.raft.VerifyLeader); err != nil {
		return ErrNotLeader
	}
	return nil
}

func (n *Node) watchLeadership(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case leading := <-n.leadership:
			n.term.Store(0)
			if leading {
				n.beginServing()
			}
		}
	}
}

func (n *Node) beginServing() {
	if err := n.await(func() raft.Future { return n.raft.Barrier(0) }); err != nil {
		n.config.Logger.Info("lost leadership before serving", "error", err)
		return
	}
	term := n.raft.CurrentTerm()
	n.term.Store(term)
	n.config.Logger.Info("serving as leader", "term", term)
}
