package broker

import (
	"maps"
	"regexp"
)

var topicName = regexp.MustCompile(`^[A-Za-z0-9._-]+$`)

func ValidateTopic(name string, partitions uint32) error {
	if len(name) > MaxTopicNameLen || !topicName.MatchString(name) || partitions == 0 || partitions > MaxPartitions {
		return ErrInvalidTopic
	}
	return nil
}

func (b *Broker) createTopic(index uint64, c CreateTopic) (Result, error) {
	if err := ValidateTopic(c.Name, c.Partitions); err != nil {
		return Result{Err: err}, nil
	}
	if _, ok := b.topics[c.Name]; ok {
		return Result{Err: ErrTopicExists}, nil
	}
	total := int(c.Partitions)
	for _, topic := range b.topics {
		total += len(topic.Partitions)
	}
	if total > MaxTotalPartitions {
		return Result{Err: ErrTooManyPartitions}, nil
	}
	if err := b.fs.RemoveAll(b.topicDir(index)); err != nil {
		return Result{}, err
	}
	topic, err := b.openTopic(index, c.Name, int(c.Partitions))
	if err != nil {
		return Result{}, err
	}
	b.topics[c.Name], b.byID[index] = topic, topic
	return Result{}, nil
}

func (b *Broker) deleteTopic(c DeleteTopic) Result {
	topic, ok := b.topics[c.Name]
	if !ok {
		return Result{Err: ErrUnknownTopic}
	}
	delete(b.topics, c.Name)
	delete(b.byID, topic.ID)
	for _, g := range b.groups {
		maps.DeleteFunc(g.offsets, func(id PartitionID, _ uint64) bool { return id.TopicID == topic.ID })
	}
	b.retired = append(b.retired, topic)
	return Result{}
}
