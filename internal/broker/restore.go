package broker

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"slices"
	"strconv"

	"github.com/ndgkhoa/event-streaming-broker/internal/fsys"
	"github.com/ndgkhoa/event-streaming-broker/internal/storage"
)

// RestoreLocal cuts the local files back to a snapshot taken on this node.
func (b *Broker) RestoreLocal(data []byte) error {
	m := manifest{groups: map[string]*group{}}
	if data != nil {
		var err error
		if m, err = decodeManifest(data); err != nil {
			return err
		}
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := b.removeUnknownTopics(m); err != nil {
		return err
	}
	return b.install(m, func(p *Partition, want manifestPartition) error {
		if p.log.Start() > want.end {
			return p.log.Reset(want.end)
		}
		if p.log.Next() < want.end {
			return fmt.Errorf("%w: log ends at %d, snapshot at %d", errManifestMismatch, p.log.Next(), want.end)
		}
		return p.log.TruncateSuffix(want.end)
	})
}

func (b *Broker) removeUnknownTopics(m manifest) error {
	if err := fsys.MkdirDurable(b.fs, b.topicsDir()); err != nil {
		return err
	}
	names, err := b.fs.ReadDir(b.topicsDir())
	if err != nil {
		return err
	}
	for _, name := range names {
		id, err := strconv.ParseUint(name, 10, 64)
		if err != nil || slices.ContainsFunc(m.topics, func(t manifestTopic) bool { return t.id == id }) {
			continue
		}
		if err := b.fs.RemoveAll(b.topicDir(id)); err != nil {
			return err
		}
	}
	return b.fs.SyncDir(b.topicsDir())
}

// RestoreFull replaces all data with a snapshot sent by the leader.
func (b *Broker) RestoreFull(source io.Reader) error {
	r := bufio.NewReaderSize(source, importBatchBytes)
	var header [8]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return fmt.Errorf("broker: read snapshot header: %w", err)
	}
	size := binary.BigEndian.Uint32(header[:])
	if size > maxManifestSize {
		return fmt.Errorf("%w: manifest of %d bytes", errManifestMismatch, size)
	}
	data := make([]byte, size)
	if _, err := io.ReadFull(r, data); err != nil {
		return fmt.Errorf("broker: read manifest: %w", err)
	}
	if crc32.ChecksumIEEE(data) != binary.BigEndian.Uint32(header[4:]) {
		return fmt.Errorf("%w: manifest checksum", errManifestMismatch)
	}
	m, err := decodeManifest(data)
	if err != nil {
		return err
	}

	b.mu.Lock()
	defer b.mu.Unlock()
	for _, topic := range slices.Concat(b.sortedTopics(), b.retired) {
		if err := topic.close(); err != nil {
			b.opts.Logger.Warn("closing replaced topic", "topic", topic.Name, "error", err)
		}
	}
	b.clear()
	if err := b.fs.RemoveAll(b.topicsDir()); err != nil {
		return err
	}
	if err := fsys.MkdirDurable(b.fs, b.topicsDir()); err != nil {
		return err
	}
	return b.install(m, func(p *Partition, want manifestPartition) error {
		return importPartition(r, p.log, want.end)
	})
}

func (b *Broker) install(m manifest, prepare func(*Partition, manifestPartition) error) error {
	b.clear()
	for _, wanted := range m.topics {
		topic, err := b.openTopic(wanted.id, wanted.name, len(wanted.partitions))
		if err != nil {
			return err
		}
		b.topics[topic.Name], b.byID[topic.ID] = topic, topic
		for i, p := range topic.Partitions {
			if err := prepare(p, wanted.partitions[i]); err != nil {
				return fmt.Errorf("restore %s/%d: %w", topic.Name, i, err)
			}
			p.producers = wanted.partitions[i].producers
		}
	}
	b.groups = m.groups
	b.failure = nil
	return nil
}

func importPartition(r io.Reader, log *storage.Log, end uint64) error {
	var header [partitionHeaderSize]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return err
	}
	if err := log.Reset(binary.BigEndian.Uint64(header[:])); err != nil {
		return err
	}
	source := io.LimitReader(r, int64(binary.BigEndian.Uint64(header[8:])))
	var pending []storage.Entry
	pendingBytes := 0
	flush := func() error {
		_, err := log.Append(pending...)
		pending, pendingBytes = pending[:0], 0
		return err
	}
	for {
		frame, err := storage.ReadFrame(source)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return err
		}
		pending = append(pending, storage.Entry{Count: frame.Count, Timestamp: frame.Timestamp, Payload: frame.Payload})
		if pendingBytes += len(frame.Payload); pendingBytes >= importBatchBytes {
			if err := flush(); err != nil {
				return err
			}
		}
	}
	if err := flush(); err != nil {
		return err
	}
	if log.Next() != end {
		return fmt.Errorf("%w: imported up to %d, want %d", errManifestMismatch, log.Next(), end)
	}
	return log.Sync()
}
