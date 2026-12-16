package server

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"sync"
	"time"

	"golang.org/x/sync/semaphore"

	"github.com/ndgkhoa/event-streaming-broker/internal/cluster"
	"github.com/ndgkhoa/event-streaming-broker/internal/group"
)

const acceptRetryDelay = 50 * time.Millisecond

type Server struct {
	config    Config
	node      *cluster.Node
	groups    *group.Coordinator
	requests  *semaphore.Weighted
	responses *semaphore.Weighted

	ctx    context.Context
	cancel context.CancelFunc

	mu       sync.Mutex
	listener net.Listener
	conns    map[*connection]struct{}
	draining bool
	active   sync.WaitGroup
}

func New(node *cluster.Node, config Config) *Server {
	ctx, cancel := context.WithCancel(context.Background())
	return &Server{
		config: config, node: node, ctx: ctx, cancel: cancel,
		requests:  semaphore.NewWeighted(config.MaxRequestMemory),
		responses: semaphore.NewWeighted(config.MaxResponseMemory),
		conns:     map[*connection]struct{}{},
		groups: group.NewCoordinator(func(name string) (uint64, uint32) {
			topic, err := node.Broker().Topic(name)
			if err != nil {
				return 0, 0
			}
			return topic.ID, uint32(len(topic.Partitions))
		}),
	}
}

func Listen(address string, tlsConfig *tls.Config) (net.Listener, error) {
	listener, err := net.Listen("tcp", address)
	if err != nil || tlsConfig == nil {
		return listener, err
	}
	return tls.NewListener(listener, tlsConfig), nil
}

func (s *Server) Serve(listener net.Listener) error {
	s.mu.Lock()
	if s.draining {
		s.mu.Unlock()
		return listener.Close()
	}
	s.listener = listener
	s.mu.Unlock()
	for {
		conn, err := listener.Accept()
		if err != nil {
			if s.ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return nil
			}
			s.config.Logger.Warn("accept failed", "error", err)
			select {
			case <-time.After(acceptRetryDelay):
				continue
			case <-s.ctx.Done():
				return nil
			}
		}
		s.admit(conn)
	}
}

func (s *Server) admit(conn net.Conn) {
	c := newConnection(s, conn)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.draining || len(s.conns) >= s.config.MaxConnections {
		s.config.Logger.Warn("rejecting connection", "remote", conn.RemoteAddr(), "open", len(s.conns))
		_ = conn.Close()
		return
	}
	s.conns[c] = struct{}{}
	s.config.ObserveConnection(1)
	s.active.Go(func() {
		c.serve()
		s.mu.Lock()
		delete(s.conns, c)
		s.mu.Unlock()
		s.config.ObserveConnection(-1)
	})
}

func (s *Server) Shutdown(ctx context.Context) error {
	s.mu.Lock()
	s.draining = true
	var err error
	if s.listener != nil {
		err = s.listener.Close()
	}
	for c := range s.conns {
		c.drain()
	}
	s.mu.Unlock()
	s.cancel()

	done := make(chan struct{})
	go func() {
		s.active.Wait()
		close(done)
	}()
	select {
	case <-done:
		return err
	case <-ctx.Done():
	}
	s.mu.Lock()
	for c := range s.conns {
		_ = c.conn.Close()
	}
	s.mu.Unlock()
	<-done
	return errors.Join(err, ctx.Err())
}
