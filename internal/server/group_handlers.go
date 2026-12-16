package server

import (
	"github.com/ndgkhoa/event-streaming-broker/internal/broker"
	"github.com/ndgkhoa/event-streaming-broker/internal/group"
	"github.com/ndgkhoa/event-streaming-broker/internal/storage"
	"github.com/ndgkhoa/event-streaming-broker/internal/wire"
)

func (s *Server) joinGroup(term uint64, m *wire.JoinGroupRequest) (wire.Message, error) {
	if len(m.Group) > maxGroupNameLen {
		return nil, group.ErrInvalidJoin
	}
	assignment, err := s.groups.Join(term, m.Group, m.Member, m.Topics, m.SessionTimeout)
	if err != nil {
		return nil, err
	}
	response := &wire.JoinGroupResponse{Member: assignment.Member, Generation: assignment.Generation}
	for _, p := range assignment.Partitions {
		response.Partitions = append(response.Partitions, wire.TopicPartition{Topic: p.Topic, Partition: p.Index})
	}
	return response, nil
}

func (s *Server) commitOffsets(term uint64, m *wire.CommitOffsetsRequest) (wire.Message, error) {
	if m.Group == "" || len(m.Group) > maxGroupNameLen {
		return nil, group.ErrInvalidJoin
	}
	if m.Member != "" || m.Generation != 0 {
		if err := s.groups.Check(term, m.Group, m.Member, m.Generation); err != nil {
			return nil, err
		}
	}
	command := broker.CommitOffsets{Group: m.Group, Generation: m.Generation}
	for _, o := range m.Offsets {
		topic, p, err := s.node.Broker().Partition(o.Topic, o.Partition)
		if err != nil {
			return nil, err
		}
		if o.Offset > p.Next() {
			return nil, storage.ErrOutOfRange
		}
		command.Offsets = append(command.Offsets, broker.PartitionOffset{
			TopicID: topic.ID, Partition: o.Partition, Offset: o.Offset,
		})
	}
	_, err := s.node.Propose(command)
	return &wire.Empty{}, err
}

func (s *Server) fetchOffsets(m *wire.FetchOffsetsRequest) (wire.Message, error) {
	if err := s.node.ConfirmLeadership(); err != nil {
		return nil, err
	}
	response := &wire.FetchOffsetsResponse{}
	for _, wanted := range m.Partitions {
		topic, _, err := s.node.Broker().Partition(wanted.Topic, wanted.Partition)
		if err != nil {
			return nil, err
		}
		id := broker.PartitionID{TopicID: topic.ID, Partition: wanted.Partition}
		offset, committed := s.node.Broker().CommittedOffset(m.Group, id)
		response.Offsets = append(response.Offsets, wire.GroupOffset{Committed: committed, Offset: offset})
	}
	return response, nil
}
