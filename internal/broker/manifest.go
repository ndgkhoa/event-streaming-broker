package broker

import (
	"cmp"
	"encoding/binary"
	"fmt"
	"maps"
	"slices"

	"github.com/ndgkhoa/event-streaming-broker/internal/codec"
)

const (
	manifestVersion      = 1
	minimumTopicSize     = 10
	minimumPartitionSize = 9
	producerSize         = 24
	minimumGroupSize     = 10
)

type manifestPartition struct {
	end       uint64
	producers map[uint64]producerState
}

type manifestTopic struct {
	id         uint64
	name       string
	partitions []manifestPartition
}

type manifest struct {
	topics []manifestTopic
	groups map[string]*group
}

func (b *Broker) encodeManifest() []byte {
	out := []byte{manifestVersion}
	topics := b.sortedTopics()
	out = codec.AppendCount(out, len(topics))
	for _, topic := range topics {
		out = binary.BigEndian.AppendUint64(out, topic.ID)
		out = codec.AppendString(out, topic.Name)
		out = codec.AppendCount(out, len(topic.Partitions))
		for _, p := range topic.Partitions {
			out = binary.BigEndian.AppendUint64(out, p.log.Next())
			out = codec.AppendCount(out, len(p.producers))
			for _, id := range slices.Sorted(maps.Keys(p.producers)) {
				out = binary.BigEndian.AppendUint64(out, id)
				out = binary.BigEndian.AppendUint64(out, p.producers[id].sequence)
				out = binary.BigEndian.AppendUint64(out, p.producers[id].base)
			}
		}
	}
	out = codec.AppendCount(out, len(b.groups))
	for _, name := range slices.Sorted(maps.Keys(b.groups)) {
		g := b.groups[name]
		out = codec.AppendString(out, name)
		out = binary.BigEndian.AppendUint64(out, g.generation)
		offsets := make([]PartitionOffset, 0, len(g.offsets))
		for id, offset := range g.offsets {
			offsets = append(offsets, PartitionOffset{PartitionID: id, Offset: offset})
		}
		slices.SortFunc(offsets, comparePartitionOffsets)
		out = appendOffsets(out, offsets)
	}
	return out
}

func comparePartitionOffsets(x, y PartitionOffset) int {
	return cmp.Or(cmp.Compare(x.TopicID, y.TopicID), cmp.Compare(x.Partition, y.Partition))
}

func decodeManifest(data []byte) (manifest, error) {
	m := manifest{groups: map[string]*group{}}
	r := codec.NewReader(data)
	if version := r.Uint8(); version != manifestVersion {
		return manifest{}, fmt.Errorf("broker: unsupported snapshot version %d", version)
	}
	m.topics = make([]manifestTopic, r.Count(minimumTopicSize))
	for i := range m.topics {
		topic := &m.topics[i]
		topic.id, topic.name = r.Uint64(), r.String()
		topic.partitions = make([]manifestPartition, r.Count(minimumPartitionSize))
		for j := range topic.partitions {
			p := &topic.partitions[j]
			p.end, p.producers = r.Uint64(), map[uint64]producerState{}
			for range r.Count(producerSize) {
				id := r.Uint64()
				p.producers[id] = producerState{sequence: r.Uint64(), base: r.Uint64()}
			}
		}
	}
	for range r.Count(minimumGroupSize) {
		name := r.String()
		g := &group{generation: r.Uint64(), offsets: map[PartitionID]uint64{}}
		for _, o := range readOffsets(r) {
			g.offsets[o.PartitionID] = o.Offset
		}
		m.groups[name] = g
	}
	if err := r.Finish(); err != nil {
		return manifest{}, fmt.Errorf("broker: decode snapshot: %w", err)
	}
	return m, nil
}
