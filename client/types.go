package client

import "github.com/ndgkhoa/event-streaming-broker/internal/record"

// Record is a message to send. The caller must not change its slices before the Ack completes.
type Record struct {
	// Key selects the partition when sending with Producer.Send. A nil key spreads messages evenly.
	Key   []byte
	Value []byte
	// Headers carry extra data next to the value, such as a trace ID.
	Headers []Header
	// Timestamp is in Unix milliseconds. Zero means the time of sending.
	Timestamp int64
}

// Header is a named value attached to a record.
type Header struct {
	Key   string
	Value []byte
}

// Message is a record read from a topic, with its position.
type Message struct {
	Record
	Topic     string
	Partition uint32
	Offset    uint64
}

// Topic describes a topic. Its partitions are numbered from 0 to Partitions-1.
type Topic struct {
	Name       string
	Partitions uint32
}

func (r Record) encodable() record.Record {
	encoded := record.Record{Key: r.Key, Value: r.Value, Timestamp: r.Timestamp}
	if len(r.Headers) > 0 {
		encoded.Headers = make([]record.Header, len(r.Headers))
		for i, h := range r.Headers {
			encoded.Headers[i] = record.Header(h)
		}
	}
	return encoded
}

func fromDecoded(decoded record.Record) Record {
	r := Record{Key: decoded.Key, Value: decoded.Value, Timestamp: decoded.Timestamp}
	if len(decoded.Headers) > 0 {
		r.Headers = make([]Header, len(decoded.Headers))
		for i, h := range decoded.Headers {
			r.Headers[i] = Header(h)
		}
	}
	return r
}
