package cluster

import (
	"errors"
	"net"
	"sync"

	"github.com/hashicorp/raft"
)

type trackedStream struct {
	raft.StreamLayer
	mu     sync.Mutex
	open   map[*trackedConn]struct{}
	closed bool
}

type trackedConn struct {
	net.Conn
	owner *trackedStream
}

func trackStream(inner raft.StreamLayer) *trackedStream {
	return &trackedStream{StreamLayer: inner, open: map[*trackedConn]struct{}{}}
}

func (s *trackedStream) Accept() (net.Conn, error) {
	conn, err := s.StreamLayer.Accept()
	if err != nil {
		return nil, err
	}
	tracked := &trackedConn{Conn: conn, owner: s}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, errors.Join(net.ErrClosed, conn.Close())
	}
	s.open[tracked] = struct{}{}
	return tracked, nil
}

func (s *trackedStream) Close() error {
	err := s.StreamLayer.Close()
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	for conn := range s.open {
		_ = conn.Conn.Close()
	}
	clear(s.open)
	return err
}

func (c *trackedConn) Close() error {
	c.owner.mu.Lock()
	delete(c.owner.open, c)
	c.owner.mu.Unlock()
	return c.Conn.Close()
}
