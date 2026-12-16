package server

import (
	"time"

	"github.com/ndgkhoa/event-streaming-broker/internal/broker"
	"github.com/ndgkhoa/event-streaming-broker/internal/cluster"
	"github.com/ndgkhoa/event-streaming-broker/internal/codec"
	"github.com/ndgkhoa/event-streaming-broker/internal/record"
	"github.com/ndgkhoa/event-streaming-broker/internal/wire"
)

const maxGroupNameLen = 200

func decode[T any, M interface {
	*T
	wire.Message
}](r *codec.Reader) (M, error) {
	message := M(new(T))
	message.Decode(r)
	if err := r.Finish(); err != nil {
		return nil, wire.Errorf(wire.CodeInvalidRequest, "malformed request")
	}
	return message, nil
}

func respond[T any, M interface {
	*T
	wire.Message
}](r *codec.Reader, handler func(M) (wire.Message, error)) (wire.Message, error) {
	request, err := decode[T, M](r)
	if err != nil {
		return nil, err
	}
	return handler(request)
}

func (s *Server) handle(api wire.API, r *codec.Reader) (wire.Message, error) {
	term, ok := s.node.ServingTerm()
	if !ok {
		return nil, cluster.ErrNotLeader
	}
	switch api {
	case wire.APIProduce:
		return respond(r, s.produce)
	case wire.APIListOffsets:
		return respond(r, s.listOffsets)
	case wire.APICreateTopic:
		return respond(r, s.createTopic)
	case wire.APIDeleteTopic:
		return respond(r, s.deleteTopic)
	case wire.APIListTopics:
		return respond(r, s.listTopics)
	case wire.APIJoinGroup:
		return respond(r, func(m *wire.JoinGroupRequest) (wire.Message, error) { return s.joinGroup(term, m) })
	case wire.APIHeartbeat:
		return respond(r, func(m *wire.HeartbeatRequest) (wire.Message, error) {
			return &wire.Empty{}, s.groups.Heartbeat(term, m.Group, m.Member, m.Generation)
		})
	case wire.APILeaveGroup:
		return respond(r, func(m *wire.LeaveGroupRequest) (wire.Message, error) {
			return &wire.Empty{}, s.groups.Leave(term, m.Group, m.Member)
		})
	case wire.APICommitOffsets:
		return respond(r, func(m *wire.CommitOffsetsRequest) (wire.Message, error) { return s.commitOffsets(term, m) })
	case wire.APIFetchOffsets:
		return respond(r, s.fetchOffsets)
	default:
		return nil, wire.Errorf(wire.CodeUnsupported, "unknown api %d", api)
	}
}

func (s *Server) produce(m *wire.ProduceRequest) (wire.Message, error) {
	if len(m.Batch) > s.config.MaxBatchBytes {
		return nil, wire.Errorf(wire.CodeTooLarge, "batch is %d bytes, limit %d", len(m.Batch), s.config.MaxBatchBytes)
	}
	if _, err := record.Decode(m.Batch); err != nil {
		return nil, err
	}
	topic, _, err := s.node.Broker().Partition(m.Topic, m.Partition)
	if err != nil {
		return nil, err
	}
	result, err := s.node.Propose(broker.Append{
		TopicID: topic.ID, Partition: m.Partition, Timestamp: time.Now().UnixMilli(), Batch: m.Batch,
	})
	if err != nil {
		return nil, err
	}
	s.config.ObserveProducedBytes(len(m.Batch))
	return &wire.ProduceResponse{Offset: result.Offset, Duplicate: result.Duplicate}, nil
}

func (s *Server) listOffsets(m *wire.ListOffsetsRequest) (wire.Message, error) {
	if err := s.node.ConfirmLeadership(); err != nil {
		return nil, err
	}
	_, p, err := s.node.Broker().Partition(m.Topic, m.Partition)
	if err != nil {
		return nil, err
	}
	return &wire.ListOffsetsResponse{Start: p.Start(), End: p.Next()}, nil
}

func (s *Server) createTopic(m *wire.CreateTopicRequest) (wire.Message, error) {
	if err := broker.ValidateTopic(m.Name, m.Partitions); err != nil {
		return nil, err
	}
	_, err := s.node.Propose(broker.CreateTopic{Name: m.Name, Partitions: m.Partitions})
	return &wire.Empty{}, err
}

func (s *Server) deleteTopic(m *wire.DeleteTopicRequest) (wire.Message, error) {
	_, err := s.node.Propose(broker.DeleteTopic{Name: m.Name})
	return &wire.Empty{}, err
}

func (s *Server) listTopics(*wire.ListTopicsRequest) (wire.Message, error) {
	if err := s.node.ConfirmLeadership(); err != nil {
		return nil, err
	}
	response := &wire.ListTopicsResponse{}
	for _, topic := range s.node.Broker().Topics() {
		response.Topics = append(response.Topics, wire.Topic{Name: topic.Name, Partitions: uint32(len(topic.Partitions))})
	}
	return response, nil
}
