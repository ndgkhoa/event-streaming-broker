package broker

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"testing"

	"pgregory.net/rapid"

	"github.com/stretchr/testify/require"

	"github.com/ndgkhoa/event-streaming-broker/internal/fsys/crashfs"
	"github.com/ndgkhoa/event-streaming-broker/internal/record"
)

const testDir = "/data"

type testingT interface {
	require.TestingT
	Helper()
}

func newBroker(t testingT, fs *crashfs.FS, manifest []byte) *Broker {
	t.Helper()
	b := New(fs, Options{Dir: testDir, SegmentBytes: 800, OnFailure: func(err error) { require.NoError(t, err) }})
	require.NoError(t, b.RestoreLocal(manifest), "restore")
	return b
}

func batch(t testingT, producer, sequence uint64, value string) []byte {
	t.Helper()
	data, err := record.Encode(producer, sequence, []record.Record{{Value: []byte(value)}})
	require.NoError(t, err)
	return data
}

func contents(t testingT, b *Broker) string {
	t.Helper()
	var out bytes.Buffer
	for _, topic := range b.Topics() {
		for i, p := range topic.Partitions {
			for offset := p.Start(); offset < p.Next(); {
				frames, err := p.Read(offset, 1<<20)
				require.NoError(t, err)
				for _, frame := range frames {
					fmt.Fprintf(&out, "%d/%d@%d:%x\n", topic.ID, i, frame.Base, frame.Payload)
					offset = frame.Next()
				}
			}
		}
	}
	return out.String()
}

func requireSameState(t testingT, got, want *Broker) {
	t.Helper()
	require.Equal(t, want.encodeManifest(), got.encodeManifest(), "metadata differs")
	require.Equal(t, contents(t, want), contents(t, got), "messages differ")
}

func drawCommand(t *rapid.T) []byte {
	name := rapid.SampledFrom([]string{"a", "b", "c"}).Draw(t, "topic")
	topicID := rapid.Uint64Range(1, 30).Draw(t, "topic id")
	partition := rapid.Uint32Range(0, 2).Draw(t, "partition")
	switch rapid.IntRange(0, 9).Draw(t, "kind") {
	case 0, 1:
		return CreateTopic{Name: name, Partitions: rapid.Uint32Range(1, 3).Draw(t, "partitions")}.Encode()
	case 2:
		return DeleteTopic{Name: name}.Encode()
	case 3:
		return CommitOffsets{
			Group: name, Generation: rapid.Uint64Range(0, 3).Draw(t, "generation"),
			Offsets: []PartitionOffset{{PartitionID: PartitionID{topicID, partition}, Offset: topicID}},
		}.Encode()
	default:
		producer, sequence := rapid.Uint64Range(0, 3).Draw(t, "producer"), rapid.Uint64Range(1, 5).Draw(t, "sequence")
		value := rapid.StringN(0, 100, 200).Draw(t, "value")
		return Append{TopicID: topicID, Partition: partition, Batch: batch(t, producer, sequence, value)}.Encode()
	}
}

func TestProducerSequence(t *testing.T) {
	b := newBroker(t, crashfs.New(), nil)
	b.Apply(1, CreateTopic{Name: "orders", Partitions: 1}.Encode())

	steps := []struct {
		name     string
		sequence uint64
		want     Result
	}{
		{name: "first", sequence: 1, want: Result{Offset: 0}},
		{name: "second", sequence: 2, want: Result{Offset: 1}},
		{name: "retry", sequence: 2, want: Result{Offset: 1, Duplicate: true}},
		{name: "old", sequence: 1, want: Result{Err: ErrStaleSequence}},
		{name: "gap", sequence: 4, want: Result{Err: ErrSequenceGap}},
		{name: "third", sequence: 3, want: Result{Offset: 2}},
	}

	for i, step := range steps {
		got := b.Apply(uint64(i+2), Append{TopicID: 1, Batch: batch(t, 9, step.sequence, step.name)}.Encode())
		require.Equal(t, step.want, got, step.name)
	}
}

func TestProducerTableIsBounded(t *testing.T) {
	b := newBroker(t, crashfs.New(), nil)
	b.Apply(1, CreateTopic{Name: "orders", Partitions: 1}.Encode())

	for i := range uint64(maxProducersPerPartition + 10) {
		b.Apply(i+2, Append{TopicID: 1, Batch: batch(t, i+1, 1, "x")}.Encode())
	}

	_, p, err := b.Partition("orders", 0)
	require.NoError(t, err)
	require.Len(t, p.producers, maxProducersPerPartition)
	require.NotContains(t, p.producers, uint64(1), "oldest producer is still present")
}

func TestStaleGenerationCannotMoveOffset(t *testing.T) {
	b := newBroker(t, crashfs.New(), nil)
	b.Apply(1, CreateTopic{Name: "orders", Partitions: 1}.Encode())
	id := PartitionID{TopicID: 1}
	commit := func(generation, offset uint64) Result {
		return b.Apply(2, CommitOffsets{
			Group: "g", Generation: generation, Offsets: []PartitionOffset{{PartitionID: id, Offset: offset}},
		}.Encode())
	}

	require.NoError(t, commit(5, 50).Err)
	require.ErrorIs(t, commit(4, 10).Err, ErrStaleGeneration)
	offset, _ := b.CommittedOffset("g", id)
	require.Equal(t, uint64(50), offset)
}

func TestDiskFailureStopsBroker(t *testing.T) {
	fs := crashfs.New()
	var reported error
	b := New(fs, Options{Dir: testDir, OnFailure: func(err error) { reported = err }})
	require.NoError(t, b.RestoreLocal(nil))
	b.Apply(1, CreateTopic{Name: "orders", Partitions: 1}.Encode())

	fs.FailWrite(true)
	got := b.Apply(2, Append{TopicID: 1, Batch: batch(t, 0, 0, "x")}.Encode())
	require.ErrorIs(t, got.Err, ErrUnavailable)

	fs.FailWrite(false)
	got = b.Apply(3, CreateTopic{Name: "later", Partitions: 1}.Encode())
	require.ErrorIs(t, got.Err, ErrUnavailable, "broker kept applying after a failure")

	require.ErrorIs(t, reported, crashfs.ErrInjected, "failure was not reported")
	_, err := b.Snapshot()
	require.ErrorIs(t, err, crashfs.ErrInjected, "failed broker produced a snapshot")
}

func TestCrashRestoreAndReplayRebuildsState(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		reference := newBroker(t, crashfs.New(), nil)
		fs := crashfs.New()
		b := newBroker(t, fs, nil)
		var commands [][]byte
		var manifest []byte
		applied := 0

		t.Repeat(map[string]func(*rapid.T){
			"apply": func(t *rapid.T) {
				command := drawCommand(t)
				commands = append(commands, command)
				index := uint64(len(commands))
				got := b.Apply(index, command)
				require.Equal(t, reference.Apply(index, command), got)
			},
			"snapshot": func(t *rapid.T) {
				s, err := b.Snapshot()
				require.NoError(t, err)
				require.NoError(t, s.Sync())
				manifest, applied = s.Manifest(), len(commands)
				require.NoError(t, s.ReleaseRetired())
			},
			"crash": func(t *rapid.T) {
				fs = fs.Crash(rand.New(rand.NewPCG(rapid.Uint64().Draw(t, "seed"), 2)))
				b = newBroker(t, fs, manifest)
				for i := applied; i < len(commands); i++ {
					b.Apply(uint64(i+1), commands[i])
				}
			},
			"": func(t *rapid.T) { requireSameState(t, b, reference) },
		})

		if manifest == nil {
			return
		}
		source, size, err := b.Export(manifest)
		require.NoError(t, err, "export")
		var stream bytes.Buffer
		n, err := stream.ReadFrom(source)
		require.NoError(t, err)
		require.Equal(t, size, n)
		follower := newBroker(t, crashfs.New(), nil)
		follower.Apply(1, CreateTopic{Name: "replaced", Partitions: 2}.Encode())
		require.NoError(t, follower.RestoreFull(&stream), "restore")
		for i := applied; i < len(commands); i++ {
			follower.Apply(uint64(i+1), commands[i])
		}
		requireSameState(t, follower, reference)
	})
}

func TestTotalPartitionsAreLimited(t *testing.T) {
	b := newBroker(t, crashfs.New(), nil)
	b.topics["large"] = &Topic{ID: 1, Name: "large", Partitions: make([]*Partition, MaxTotalPartitions-1)}
	got := b.Apply(2, CreateTopic{Name: "over", Partitions: 2}.Encode())
	require.ErrorIs(t, got.Err, ErrTooManyPartitions)

	got = b.Apply(3, CreateTopic{Name: "fits", Partitions: 1}.Encode())
	require.NoError(t, got.Err)
}
