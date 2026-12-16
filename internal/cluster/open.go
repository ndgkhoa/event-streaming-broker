package cluster

import (
	"errors"
	"fmt"
	"path/filepath"

	"github.com/hashicorp/raft"
	raftboltdb "github.com/hashicorp/raft-boltdb/v2"
	"go.etcd.io/bbolt"

	"github.com/ndgkhoa/event-streaming-broker/internal/broker"
	"github.com/ndgkhoa/event-streaming-broker/internal/fsys"
	"github.com/ndgkhoa/event-streaming-broker/internal/raftlog"
	"github.com/ndgkhoa/event-streaming-broker/internal/storage"
)

func (n *Node) open() error {
	disk := fsys.Disk{}
	raftDir := filepath.Join(n.config.DataDir, "raft")
	if err := fsys.MkdirDurable(disk, raftDir); err != nil {
		return err
	}
	var err error
	// Opened first because its file lock keeps a second process out of the data directory.
	if n.stable, err = raftboltdb.New(raftboltdb.Options{
		Path: filepath.Join(raftDir, "stable.db"), BoltOptions: &bbolt.Options{Timeout: dataDirLockTimeout},
	}); err != nil {
		return fmt.Errorf("lock data directory %s: %w", n.config.DataDir, err)
	}
	n.broker = broker.New(disk, broker.Options{
		Dir: n.config.DataDir, SegmentBytes: n.config.SegmentBytes, Logger: n.config.Logger, OnFailure: n.fail,
	})
	options := storage.Options{SegmentBytes: n.config.SegmentBytes, Logger: n.config.Logger}
	if n.log, err = raftlog.Open(disk, filepath.Join(raftDir, "log"), options); err != nil {
		return err
	}
	if err := disk.SyncDir(raftDir); err != nil {
		return err
	}
	snapshots, err := openSnapshotStore(disk, filepath.Join(raftDir, "snapshots"), n.broker.Export)
	if err != nil {
		return err
	}
	if err := n.restore(snapshots); err != nil {
		return fmt.Errorf("restore local state: %w", err)
	}
	return n.startRaft(snapshots)
}

func (n *Node) restore(snapshots *snapshotStore) error {
	metas, err := snapshots.List()
	if err != nil {
		return err
	}
	if len(metas) == 0 {
		return n.broker.RestoreLocal(nil)
	}
	latest := metas[0]
	if err := n.log.DiscardBefore(latest.Index); err != nil {
		return err
	}
	_, body, err := snapshots.read(latest.ID)
	if err != nil {
		return err
	}
	kind, manifest, err := readKind(body)
	if err == nil && kind == kindFull {
		err = n.broker.RestoreFull(body)
	} else if err == nil {
		err = n.broker.RestoreLocal(manifest)
	}
	return errors.Join(err, body.Close())
}

func (n *Node) startRaft(snapshots *snapshotStore) error {
	config := n.config.raftConfig()
	config.NotifyCh = n.leadership
	stream := n.config.Stream
	if stream == nil {
		var err error
		stream, err = listenRaft(n.config.RaftBind, n.self.RaftAddr, n.config.ServerTLS, n.config.ClientTLS)
		if err != nil {
			return fmt.Errorf("listen for raft: %w", err)
		}
	}
	n.transport = raft.NewNetworkTransportWithConfig(&raft.NetworkTransportConfig{
		Stream: trackStream(stream), MaxPool: n.config.TransportPoolSize, Timeout: n.config.TransportTimeout, Logger: config.Logger,
	})
	logs := &failingLogStore{Store: n.log, onFailure: n.fail}
	exists, err := raft.HasExistingState(logs, n.stable, snapshots)
	if err != nil {
		return err
	}
	if !exists {
		if err := raft.BootstrapCluster(config, logs, n.stable, snapshots, n.transport, n.config.bootstrap()); err != nil {
			return fmt.Errorf("bootstrap: %w", err)
		}
	}
	cache, err := raft.NewLogCache(logCacheEntries, logs)
	if err != nil {
		return err
	}
	machine := &fsm{
		broker: n.broker, onFailure: n.fail,
		onSnapshot: func() { n.snapshottedAt.Store(n.log.Written()) },
	}
	n.raft, err = raft.NewRaft(config, machine, cache, n.stable, snapshots, n.transport)
	return err
}

type failingLogStore struct {
	*raftlog.Store
	onFailure func(error)
}

func (s *failingLogStore) StoreLog(log *raft.Log) error { return s.StoreLogs([]*raft.Log{log}) }

func (s *failingLogStore) StoreLogs(logs []*raft.Log) error {
	err := s.Store.StoreLogs(logs)
	if s.Err() != nil {
		s.onFailure(fmt.Errorf("raft log: %w", s.Err()))
	}
	return err
}
