package server

import (
	"bufio"
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ndgkhoa/event-streaming-broker/internal/codec"
	"github.com/ndgkhoa/event-streaming-broker/internal/wire"
)

const readBufferSize = 64 << 10

var errDraining = errors.New("server is shutting down")

type connection struct {
	server   *Server
	conn     net.Conn
	slots    chan struct{}
	handlers sync.WaitGroup
	draining atomic.Bool
	ctx      context.Context
	cancel   context.CancelFunc

	write sync.Mutex
}

func newConnection(s *Server, conn net.Conn) *connection {
	ctx, cancel := context.WithCancel(s.ctx)
	return &connection{
		server: s, conn: conn, slots: make(chan struct{}, s.config.MaxRequestsPerConn), ctx: ctx, cancel: cancel,
	}
}

func (c *connection) drain() {
	c.draining.Store(true)
	_ = c.conn.SetReadDeadline(time.Now())
}

func (c *connection) serve() {
	err := c.read()
	if !c.draining.Load() {
		c.cancel()
	}
	c.handlers.Wait()
	c.cancel()
	_ = c.conn.Close()
	if !errors.Is(err, io.EOF) && !c.draining.Load() {
		c.server.config.Logger.Debug("connection closed", "remote", c.conn.RemoteAddr(), "error", err)
	}
}

func (c *connection) read() error {
	if err := c.handshake(); err != nil {
		return err
	}
	reader := bufio.NewReaderSize(c.conn, readBufferSize)
	for {
		if err := c.waitAtMost(c.server.config.IdleTimeout); err != nil {
			return err
		}
		length, err := wire.ReadLength(reader, c.server.config.maxFrameBytes())
		if err != nil {
			return err
		}
		if err := c.acquire(int64(length)); err != nil {
			return err
		}
		header, r, err := c.readRequest(reader, length)
		if err != nil {
			c.release(int64(length))
			return err
		}
		c.handlers.Go(func() {
			defer c.release(int64(length))
			c.handle(header, r)
		})
	}
}

func (c *connection) waitAtMost(timeout time.Duration) error {
	if err := c.conn.SetReadDeadline(time.Now().Add(timeout)); err != nil {
		return err
	}
	if c.draining.Load() {
		return errDraining
	}
	return nil
}

func (c *connection) readRequest(reader io.Reader, length int) (wire.RequestHeader, *codec.Reader, error) {
	if err := c.waitAtMost(c.server.config.ReadTimeout); err != nil {
		return wire.RequestHeader{}, nil, err
	}
	body := make([]byte, length)
	if _, err := io.ReadFull(reader, body); err != nil {
		return wire.RequestHeader{}, nil, err
	}
	return wire.DecodeRequestHeader(body)
}

func (c *connection) handshake() error {
	conn, ok := c.conn.(*tls.Conn)
	if !ok {
		return nil
	}
	ctx, cancel := context.WithTimeout(c.ctx, c.server.config.TLSHandshakeTimeout)
	defer cancel()
	return conn.HandshakeContext(ctx)
}

func (c *connection) acquire(size int64) error {
	select {
	case c.slots <- struct{}{}:
	case <-c.ctx.Done():
		return c.ctx.Err()
	}
	if err := c.server.requests.Acquire(c.ctx, size); err != nil {
		<-c.slots
		return err
	}
	return nil
}

func (c *connection) release(size int64) {
	c.server.requests.Release(size)
	<-c.slots
}

func (c *connection) handle(header wire.RequestHeader, r *codec.Reader) {
	started := time.Now()
	response, cleanup, err := c.dispatch(header, r)
	defer cleanup()
	outcome := "ok"
	var failure *wire.Error
	if err != nil {
		failure = c.server.translate(c.server.confirmRejection(err))
		outcome = "error"
		if failure.Code == wire.CodeInternal {
			c.server.config.Logger.Error("request failed", "api", header.API, "error", err)
		}
	}
	c.respond(wire.EncodeResponse(header.Correlation, response, failure))
	c.server.config.Observe(header.API.String(), outcome, time.Since(started))
}

func (c *connection) dispatch(header wire.RequestHeader, r *codec.Reader) (response wire.Message, cleanup func(), err error) {
	cleanup = noRelease
	defer func() {
		if recovered := recover(); recovered != nil {
			c.server.config.Logger.Error("request handler panicked",
				"api", header.API, "panic", recovered, "stack", string(debug.Stack()))
			err = wire.Errorf(wire.CodeInternal, "internal error")
		}
	}()
	if header.Version != wire.Version {
		return nil, cleanup, wire.Errorf(wire.CodeUnsupported, "unsupported protocol version %d", header.Version)
	}
	if header.API == wire.APIFetch {
		return c.server.fetch(c.ctx, r)
	}
	response, err = c.server.handle(header.API, r)
	return response, cleanup, err
}

func (c *connection) respond(frame []byte) {
	c.write.Lock()
	defer c.write.Unlock()
	err := c.conn.SetWriteDeadline(time.Now().Add(c.server.config.WriteTimeout))
	if err == nil {
		_, err = c.conn.Write(frame)
	}
	if err != nil {
		c.cancel()
		_ = c.conn.Close()
	}
}
