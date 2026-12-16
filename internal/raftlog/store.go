package raftlog

import (
	"encoding/binary"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/hashicorp/raft"

	"github.com/ndgkhoa/event-streaming-broker/internal/codec"
	"github.com/ndgkhoa/event-streaming-broker/internal/fsys"
	"github.com/ndgkhoa/event-streaming-broker/internal/storage"
)

var (
	_ raft.LogStore          = (*Store)(nil)
	_ raft.MonotonicLogStore = (*Store)(nil)
)

type Store struct {
	log     *storage.Log
	written atomic.Int64
}

func Open(fs fsys.FS, dir string, opts storage.Options) (*Store, error) {
	log, err := storage.Open(fs, dir, opts)
	if err != nil {
		return nil, err
	}
	return &Store{log: log}, nil
}

// IsMonotonic tells Raft that entries must be stored without gaps.
func (s *Store) IsMonotonic() bool { return true }

func (s *Store) Written() int64 { return s.written.Load() }

func (s *Store) Bytes() int64 { return s.log.Bytes() }

func (s *Store) Err() error { return s.log.Err() }

func (s *Store) Close() error { return s.log.Close() }

func (s *Store) empty() bool { return s.log.Start() == s.log.Next() }

func (s *Store) FirstIndex() (uint64, error) {
	if s.empty() {
		return 0, nil
	}
	return s.log.Start(), nil
}

func (s *Store) LastIndex() (uint64, error) {
	if s.empty() {
		return 0, nil
	}
	return s.log.Next() - 1, nil
}

// DiscardBefore clears a log that ends before index, the last one covered by a snapshot.
func (s *Store) DiscardBefore(index uint64) error {
	if last, _ := s.LastIndex(); s.empty() || last >= index {
		return nil
	}
	return s.log.Reset(index + 1)
}

func (s *Store) GetLog(index uint64, out *raft.Log) error {
	frames, err := s.log.Read(index, 1)
	if errors.Is(err, storage.ErrOutOfRange) || (err == nil && len(frames) == 0) {
		return raft.ErrLogNotFound
	}
	if err != nil {
		return err
	}
	return decode(frames[0], out)
}

func (s *Store) StoreLog(log *raft.Log) error { return s.StoreLogs([]*raft.Log{log}) }

func (s *Store) StoreLogs(logs []*raft.Log) error {
	if len(logs) == 0 {
		return nil
	}
	if s.empty() && s.log.Next() != logs[0].Index {
		if err := s.log.Reset(logs[0].Index); err != nil {
			return err
		}
	}
	next := s.log.Next()
	entries := make([]storage.Entry, len(logs))
	total := int64(0)
	for i, log := range logs {
		if log.Index != next+uint64(i) {
			return fmt.Errorf("raftlog: index %d does not follow %d", log.Index, next+uint64(i)-1)
		}
		entries[i] = encode(log)
		total += int64(len(entries[i].Payload))
	}
	if _, err := s.log.Append(entries...); err != nil {
		return err
	}
	if err := s.log.Sync(); err != nil {
		return err
	}
	s.written.Add(total)
	return nil
}

func (s *Store) DeleteRange(low, high uint64) error {
	if s.empty() {
		return nil
	}
	first, last := s.log.Start(), s.log.Next()-1
	switch {
	case low <= first && high >= last:
		return s.log.Reset(last + 1)
	case low <= first:
		return s.log.TruncatePrefix(high + 1)
	case high >= last:
		return s.log.TruncateSuffix(low)
	default:
		return fmt.Errorf("raftlog: cannot delete [%d, %d] from the middle of [%d, %d]", low, high, first, last)
	}
}

func encode(log *raft.Log) storage.Entry {
	payload := make([]byte, 0, len(log.Data)+len(log.Extensions)+32)
	payload = append(payload, byte(log.Type))
	payload = binary.BigEndian.AppendUint64(payload, log.Term)
	payload = codec.AppendBytes(payload, log.Extensions)
	payload = codec.AppendBytes(payload, log.Data)
	var timestamp int64
	if !log.AppendedAt.IsZero() {
		timestamp = log.AppendedAt.UnixNano()
	}
	return storage.Entry{Count: 1, Timestamp: timestamp, Payload: payload}
}

func decode(frame storage.Frame, out *raft.Log) error {
	r := codec.NewReader(frame.Payload)
	*out = raft.Log{
		Index:      frame.Base,
		Type:       raft.LogType(r.Uint8()),
		Term:       r.Uint64(),
		Extensions: r.Bytes(),
		Data:       r.Bytes(),
	}
	if frame.Timestamp != 0 {
		out.AppendedAt = time.Unix(0, frame.Timestamp)
	}
	return r.Finish()
}
