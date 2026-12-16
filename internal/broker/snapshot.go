package broker

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"slices"
)

const (
	maxManifestSize     = 1 << 30
	partitionHeaderSize = 16
	importBatchBytes    = 1 << 20
)

type Snapshot struct {
	broker  *Broker
	data    []byte
	topics  []*Topic
	retired []*Topic
}

func (b *Broker) Snapshot() (*Snapshot, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if b.failure != nil {
		return nil, b.failure
	}
	return &Snapshot{
		broker:  b,
		data:    b.encodeManifest(),
		topics:  b.sortedTopics(),
		retired: slices.Clone(b.retired),
	}, nil
}

func (s *Snapshot) Manifest() []byte { return s.data }

func (s *Snapshot) Sync() error {
	for _, topic := range s.topics {
		for _, p := range topic.Partitions {
			if err := p.log.Sync(); err != nil {
				return fmt.Errorf("sync topic %s: %w", topic.Name, err)
			}
		}
	}
	return nil
}

// ReleaseRetired removes files of topics deleted before the snapshot.
func (s *Snapshot) ReleaseRetired() error {
	s.broker.mu.Lock()
	defer s.broker.mu.Unlock()
	var errs []error
	s.broker.retired = slices.DeleteFunc(s.broker.retired, func(topic *Topic) bool {
		if !slices.Contains(s.retired, topic) {
			return false
		}
		errs = append(errs, topic.close(), s.broker.fs.RemoveAll(s.broker.topicDir(topic.ID)))
		return true
	})
	return errors.Join(errs...)
}

func (b *Broker) Export(data []byte) (io.Reader, int64, error) {
	m, err := decodeManifest(data)
	if err != nil {
		return nil, 0, err
	}
	b.mu.RLock()
	defer b.mu.RUnlock()
	known := map[uint64]*Topic{}
	for _, topic := range slices.Concat(b.sortedTopics(), b.retired) {
		known[topic.ID] = topic
	}
	prefix := binary.BigEndian.AppendUint32(nil, uint32(len(data)))
	prefix = binary.BigEndian.AppendUint32(prefix, crc32.ChecksumIEEE(data))
	prefix = append(prefix, data...)
	readers := []io.Reader{bytes.NewReader(prefix)}
	size := int64(len(prefix))
	for _, topic := range m.topics {
		live := known[topic.id]
		if live == nil || len(live.Partitions) != len(topic.partitions) {
			return nil, 0, fmt.Errorf("%w: topic %s is gone", errManifestMismatch, topic.name)
		}
		for i, p := range topic.partitions {
			export, err := live.Partitions[i].log.Export(p.end)
			if err != nil {
				return nil, 0, fmt.Errorf("export %s/%d: %w", topic.name, i, err)
			}
			header := binary.BigEndian.AppendUint64(nil, export.Start)
			header = binary.BigEndian.AppendUint64(header, uint64(export.Size))
			readers = append(readers, bytes.NewReader(header), export)
			size += partitionHeaderSize + export.Size
		}
	}
	return io.MultiReader(readers...), size, nil
}
