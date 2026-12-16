package client

import (
	"bufio"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"time"

	"github.com/ndgkhoa/event-streaming-broker/internal/codec"
	"github.com/ndgkhoa/event-streaming-broker/internal/wire"
)

type connection struct {
	address string
	conn    net.Conn
	limit   int
	timeout time.Duration
	done    chan struct{}

	write sync.Mutex

	mu      sync.Mutex
	next    uint32
	pending map[uint32]chan *codec.Reader
	err     error
	retired bool
}

func dial(ctx context.Context, address string, config Config) (*connection, error) {
	ctx, cancel := context.WithTimeout(ctx, config.DialTimeout)
	defer cancel()
	var conn net.Conn
	var err error
	if config.TLS != nil {
		conn, err = (&tls.Dialer{Config: config.TLS}).DialContext(ctx, "tcp", address)
	} else {
		conn, err = (&net.Dialer{}).DialContext(ctx, "tcp", address)
	}
	if err != nil {
		return nil, err
	}
	c := &connection{
		address: address, conn: conn, limit: config.MaxResponseBytes + responseOverhead,
		timeout: config.RequestTimeout, done: make(chan struct{}), pending: map[uint32]chan *codec.Reader{},
	}
	go c.read()
	return c, nil
}

func (c *connection) alive() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.err == nil && !c.retired
}

func (c *connection) close(reason error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.err != nil {
		return
	}
	c.err = reason
	close(c.done)
	_ = c.conn.Close()
}

func (c *connection) retire() {
	c.mu.Lock()
	c.retired = true
	idle := len(c.pending) == 0
	c.mu.Unlock()
	if idle {
		c.close(errReplaced)
	}
}

func (c *connection) read() {
	reader := bufio.NewReaderSize(c.conn, 64<<10)
	for {
		body, err := readBody(reader, c.limit)
		if err != nil {
			c.close(fmt.Errorf("broker: connection to %s lost: %w", c.address, err))
			return
		}
		correlation, r, err := wire.DecodeResponseHeader(body)
		if err != nil {
			c.close(err)
			return
		}
		c.mu.Lock()
		waiter := c.pending[correlation]
		delete(c.pending, correlation)
		c.mu.Unlock()
		if waiter != nil {
			waiter <- r
		}
	}
}

func readBody(r io.Reader, limit int) ([]byte, error) {
	length, err := wire.ReadLength(r, limit)
	if err != nil {
		return nil, err
	}
	body := make([]byte, length)
	_, err = io.ReadFull(r, body)
	return body, err
}

func (c *connection) roundTrip(ctx context.Context, request wire.Request, response wire.Message) error {
	waiter := make(chan *codec.Reader, 1)
	c.mu.Lock()
	if c.err != nil || c.retired {
		err := c.err
		c.mu.Unlock()
		return errors.Join(errConnectionGone, err)
	}
	c.next++
	correlation := c.next
	c.pending[correlation] = waiter
	c.mu.Unlock()
	defer c.finish(correlation)

	if err := c.send(wire.EncodeRequest(correlation, request)); err != nil {
		return err
	}
	select {
	case r := <-waiter:
		return wire.DecodeResponse(r, response)
	case <-ctx.Done():
		return ctx.Err()
	case <-c.done:
		c.mu.Lock()
		defer c.mu.Unlock()
		return errors.Join(errConnectionGone, c.err)
	}
}

var (
	errConnectionGone = errors.New("broker: connection closed")
	errReplaced       = errors.New("broker: connection replaced")
)

func (c *connection) finish(correlation uint32) {
	c.mu.Lock()
	delete(c.pending, correlation)
	idle := c.retired && len(c.pending) == 0
	c.mu.Unlock()
	if idle {
		c.close(errReplaced)
	}
}

func (c *connection) send(frame []byte) error {
	c.write.Lock()
	defer c.write.Unlock()
	if err := c.conn.SetWriteDeadline(time.Now().Add(c.timeout)); err != nil {
		return err
	}
	if _, err := c.conn.Write(frame); err != nil {
		c.close(err)
		return err
	}
	return nil
}
