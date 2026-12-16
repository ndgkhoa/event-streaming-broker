package cluster

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"path/filepath"
	"strings"

	"github.com/hashicorp/raft"

	"github.com/ndgkhoa/event-streaming-broker/internal/fsys"
)

func (s *snapshotStore) Create(
	version raft.SnapshotVersion, index, term uint64, configuration raft.Configuration,
	configurationIndex uint64, _ raft.Transport,
) (raft.SnapshotSink, error) {
	meta := raft.SnapshotMeta{
		Version: version, ID: fmt.Sprintf("%020d-%020d", index, term), Index: index, Term: term,
		Configuration: configuration, ConfigurationIndex: configurationIndex,
	}
	encoded, err := json.Marshal(meta)
	if err != nil {
		return nil, err
	}
	path := filepath.Join(s.dir, meta.ID+".tmp")
	file, err := s.fs.Create(path)
	if err != nil {
		return nil, err
	}
	sink := &snapshotSink{store: s, id: meta.ID, path: path, file: file}
	prefix := binary.BigEndian.AppendUint32(nil, uint32(len(encoded)))
	prefix = binary.BigEndian.AppendUint32(prefix, crc32.ChecksumIEEE(encoded))
	if _, err := sink.Write(append(prefix, encoded...)); err != nil {
		return nil, errors.Join(err, sink.Cancel())
	}
	return sink, nil
}

type snapshotSink struct {
	store    *snapshotStore
	id       string
	path     string
	file     fsys.File
	position int64
	closed   bool
}

func (s *snapshotSink) ID() string { return s.id }

func (s *snapshotSink) Write(p []byte) (int, error) {
	n, err := s.file.WriteAt(p, s.position)
	s.position += int64(n)
	return n, err
}

func (s *snapshotSink) Cancel() error {
	if s.closed {
		return nil
	}
	s.closed = true
	return errors.Join(s.file.Close(), s.store.fs.Remove(s.path))
}

func (s *snapshotSink) Close() error {
	if s.closed {
		return nil
	}
	if err := s.file.Sync(); err != nil {
		return errors.Join(err, s.Cancel())
	}
	s.closed = true
	if err := s.file.Close(); err != nil {
		return err
	}
	if err := s.store.fs.Rename(s.path, filepath.Join(s.store.dir, s.id+snapshotSuffix)); err != nil {
		return err
	}
	if err := s.store.fs.SyncDir(s.store.dir); err != nil {
		return err
	}
	return s.store.removeOlderThan(s.id)
}

func (s *snapshotStore) removeOlderThan(id string) error {
	names, err := s.names()
	if err != nil {
		return err
	}
	for _, name := range names {
		if strings.TrimSuffix(name, snapshotSuffix) < id {
			if err := s.fs.Remove(filepath.Join(s.dir, name)); err != nil {
				return err
			}
		}
	}
	return nil
}
