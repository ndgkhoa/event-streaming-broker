package cluster

import (
	"fmt"
	"io"

	"github.com/hashicorp/raft"

	"github.com/ndgkhoa/event-streaming-broker/internal/broker"
)

type fsm struct {
	broker     *broker.Broker
	onSnapshot func()
	onFailure  func(error)
}

func (f *fsm) Apply(log *raft.Log) any {
	return f.broker.Apply(log.Index, log.Data)
}

func (f *fsm) Snapshot() (raft.FSMSnapshot, error) {
	snapshot, err := f.broker.Snapshot()
	if err != nil {
		return nil, err
	}
	return &fsmSnapshot{snapshot: snapshot, onDone: f.onSnapshot}, nil
}

func (f *fsm) Restore(source io.ReadCloser) error {
	if err := restoreFull(f.broker, source); err != nil {
		err = fmt.Errorf("restore snapshot from leader: %w", err)
		f.onFailure(err)
		return err
	}
	return nil
}

func restoreFull(b *broker.Broker, source io.Reader) error {
	kind, _, err := readKind(source)
	if err != nil {
		return err
	}
	if kind != kindFull {
		return errCorruptSnapshot
	}
	return b.RestoreFull(source)
}

type fsmSnapshot struct {
	snapshot *broker.Snapshot
	onDone   func()
}

func (s *fsmSnapshot) Persist(sink raft.SnapshotSink) error {
	if err := s.snapshot.Sync(); err != nil {
		return err
	}
	if err := writeReference(sink, s.snapshot.Manifest()); err != nil {
		return err
	}
	if err := sink.Close(); err != nil {
		return err
	}
	s.onDone()
	return s.snapshot.ReleaseRetired()
}

func (s *fsmSnapshot) Release() {}
