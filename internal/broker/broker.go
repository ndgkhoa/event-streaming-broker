package broker

import (
	"cmp"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/ndgkhoa/event-streaming-broker/internal/fsys"
	"github.com/ndgkhoa/event-streaming-broker/internal/record"
	"github.com/ndgkhoa/event-streaming-broker/internal/storage"
)

const (
	MaxPartitions      = 1024
	MaxTotalPartitions = 8192
	MaxTopicNameLen    = 200
)

var (
	ErrTopicExists       = errors.New("topic already exists")
	ErrUnknownTopic      = errors.New("unknown topic or partition")
	ErrInvalidTopic      = errors.New("invalid topic name or partition count")
	ErrTooManyPartitions = errors.New("cluster partition limit reached")
	ErrStaleGeneration   = errors.New("stale group generation")
	ErrStaleSequence     = errors.New("producer sequence is older than the last one stored")
	ErrSequenceGap       = errors.New("producer sequence skips a batch")
	ErrUnavailable       = errors.New("broker stopped after a local failure")
	errManifestMismatch  = errors.New("broker: partition data does not match the snapshot")
)

type Options struct {
	Dir          string
	SegmentBytes int64
	Logger       *slog.Logger
	OnFailure    func(error)
}

type Topic struct {
	ID         uint64
	Name       string
	Partitions []*Partition
}

type Result struct {
	Err       error
	Offset    uint64
	Duplicate bool
}

type group struct {
	generation uint64
	offsets    map[PartitionID]uint64
}

type Broker struct {
	fs   fsys.FS
	opts Options

	mu      sync.RWMutex
	topics  map[string]*Topic
	byID    map[uint64]*Topic
	groups  map[string]*group
	retired []*Topic
	failure error
}

func New(fs fsys.FS, opts Options) *Broker {
	if opts.Logger == nil {
		opts.Logger = slog.New(slog.DiscardHandler)
	}
	if opts.OnFailure == nil {
		opts.OnFailure = func(error) {}
	}
	b := &Broker{fs: fs, opts: opts}
	b.clear()
	return b
}

func (b *Broker) clear() {
	b.topics, b.byID, b.groups, b.retired = map[string]*Topic{}, map[uint64]*Topic{}, map[string]*group{}, nil
}

// Apply executes a committed command. It must give the same result on every node.
func (b *Broker) Apply(index uint64, data []byte) Result {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.failure != nil {
		return Result{Err: ErrUnavailable}
	}
	command, err := decodeCommand(data)
	var result Result
	if err == nil {
		result, err = b.apply(index, command)
	}
	if err != nil {
		b.failure = fmt.Errorf("apply index %d: %w", index, err)
		b.opts.OnFailure(b.failure)
		return Result{Err: ErrUnavailable}
	}
	return result
}

func (b *Broker) apply(index uint64, command any) (Result, error) {
	switch c := command.(type) {
	case CreateTopic:
		return b.createTopic(index, c)
	case DeleteTopic:
		return b.deleteTopic(c), nil
	case Append:
		topic, ok := b.byID[c.TopicID]
		if !ok || int(c.Partition) >= len(topic.Partitions) {
			return Result{Err: ErrUnknownTopic}, nil
		}
		info, err := record.Inspect(c.Batch)
		if err != nil {
			return Result{Err: err}, nil
		}
		return topic.Partitions[c.Partition].append(c, info)
	case CommitOffsets:
		return b.commitOffsets(c), nil
	default:
		return Result{}, fmt.Errorf("broker: unexpected command %T", command)
	}
}

func (b *Broker) commitOffsets(c CommitOffsets) Result {
	g := b.groups[c.Group]
	if g == nil {
		g = &group{offsets: map[PartitionID]uint64{}}
		b.groups[c.Group] = g
	}
	if c.Generation < g.generation {
		return Result{Err: ErrStaleGeneration}
	}
	g.generation = c.Generation
	for _, o := range c.Offsets {
		if topic, ok := b.byID[o.TopicID]; ok && int(o.Partition) < len(topic.Partitions) {
			g.offsets[o.PartitionID] = o.Offset
		}
	}
	return Result{}
}

func (b *Broker) topicsDir() string { return filepath.Join(b.opts.Dir, "topics") }

func (b *Broker) topicDir(id uint64) string {
	return filepath.Join(b.topicsDir(), strconv.FormatUint(id, 10))
}

func (b *Broker) openTopic(id uint64, name string, partitions int) (*Topic, error) {
	topic := &Topic{ID: id, Name: name}
	for i := range partitions {
		dir := filepath.Join(b.topicDir(id), strconv.Itoa(i))
		log, err := storage.Open(b.fs, dir, storage.Options{SegmentBytes: b.opts.SegmentBytes, Logger: b.opts.Logger})
		if err != nil {
			return nil, errors.Join(err, topic.close())
		}
		topic.Partitions = append(topic.Partitions, newPartition(log))
	}
	return topic, nil
}

func (t *Topic) close() error {
	var errs []error
	for _, p := range t.Partitions {
		errs = append(errs, p.log.Close())
		p.announce()
	}
	return errors.Join(errs...)
}

func (b *Broker) Topic(name string) (*Topic, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if topic, ok := b.topics[name]; ok {
		return topic, nil
	}
	return nil, ErrUnknownTopic
}

func (b *Broker) Partition(name string, partition uint32) (*Topic, *Partition, error) {
	topic, err := b.Topic(name)
	if err != nil {
		return nil, nil, err
	}
	if int(partition) >= len(topic.Partitions) {
		return nil, nil, ErrUnknownTopic
	}
	return topic, topic.Partitions[partition], nil
}

func (b *Broker) Topics() []*Topic {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.sortedTopics()
}

func (b *Broker) sortedTopics() []*Topic {
	return slices.SortedFunc(maps.Values(b.byID), func(x, y *Topic) int { return cmp.Compare(x.ID, y.ID) })
}

func (b *Broker) CommittedOffset(groupName string, id PartitionID) (uint64, bool) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if g, ok := b.groups[groupName]; ok {
		offset, ok := g.offsets[id]
		return offset, ok
	}
	return 0, false
}

func (b *Broker) EnforceRetention(policy storage.Retention, now time.Time) error {
	var errs []error
	for _, topic := range b.Topics() {
		for i, p := range topic.Partitions {
			removed, err := p.log.Enforce(policy, now)
			if err != nil && !errors.Is(err, storage.ErrClosed) {
				errs = append(errs, fmt.Errorf("retention for %s/%d: %w", topic.Name, i, err))
			}
			if removed > 0 {
				b.opts.Logger.Info("removed expired segments", "topic", topic.Name, "partition", i, "segments", removed)
			}
		}
	}
	return errors.Join(errs...)
}

func (b *Broker) Err() error {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.failure
}

func (b *Broker) Close() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	var errs []error
	for _, topic := range b.byID {
		errs = append(errs, topic.close())
	}
	for _, topic := range b.retired {
		errs = append(errs, topic.close())
	}
	b.clear()
	return errors.Join(errs...)
}
