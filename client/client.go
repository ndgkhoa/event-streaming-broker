package client

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/ndgkhoa/event-streaming-broker/internal/wire"
)

var (
	// ErrClosed is returned after the client, producer or consumer was closed.
	ErrClosed = errors.New("broker: client closed")
	// ErrUnknownTopic means the topic or the partition does not exist.
	ErrUnknownTopic error = &wire.Error{Code: wire.CodeUnknownTopic, Message: "unknown topic or partition"}
	// ErrTopicExists is returned by CreateTopic when the name is taken.
	ErrTopicExists error = &wire.Error{Code: wire.CodeTopicExists, Message: "topic already exists"}
	// ErrOffsetOutOfRange means the offset was removed by retention or is not written yet.
	ErrOffsetOutOfRange error = &wire.Error{Code: wire.CodeOffsetOutOfRange, Message: "offset out of range"}
	// ErrRebalanced means the group changed, so the last messages may be delivered again.
	ErrRebalanced error = &wire.Error{Code: wire.CodeRebalance, Message: "group membership changed"}

	errUnknownMember error = &wire.Error{Code: wire.CodeUnknownMember, Message: "unknown group member"}
)

const (
	minBackoff       = 20 * time.Millisecond
	maxBackoff       = time.Second
	responseOverhead = 1 << 20
)

// Config configures a Client. Only Addresses is required.
type Config struct {
	// Addresses of the nodes. One reachable node is enough to find the leader.
	Addresses []string
	// TLS enables TLS. Nil means plain TCP.
	TLS *tls.Config
	// DialTimeout limits one connection attempt. Default 1s.
	DialTimeout time.Duration
	// RequestTimeout limits one attempt. Retries go on until the context ends. Default 10s.
	RequestTimeout time.Duration
	// MaxResponseBytes limits the size of one response. Default 64 MiB.
	MaxResponseBytes int
}

type channel int

const (
	dataChannel channel = iota
	controlChannel
	channelCount
)

// Client talks to the cluster. Create it with New.
type Client struct {
	config Config

	mu     sync.Mutex
	leader string
	next   int
	conns  [channelCount]*connection
	closed bool
}

// New returns a client. It connects when the first request is made.
func New(config Config) (*Client, error) {
	if len(config.Addresses) == 0 {
		return nil, errors.New("broker: at least one address is required")
	}
	if config.DialTimeout <= 0 {
		config.DialTimeout = time.Second
	}
	if config.RequestTimeout <= 0 {
		config.RequestTimeout = 10 * time.Second
	}
	if config.MaxResponseBytes <= 0 {
		config.MaxResponseBytes = 64 << 20
	}
	return &Client{config: config}, nil
}

// Close drops the connections. Requests in progress fail with ErrClosed.
func (c *Client) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closed = true
	for i, conn := range c.conns {
		if conn != nil {
			conn.close(ErrClosed)
			c.conns[i] = nil
		}
	}
	return nil
}

func (c *Client) target() string {
	if c.leader != "" {
		return c.leader
	}
	address := c.config.Addresses[c.next%len(c.config.Addresses)]
	c.next++
	return address
}

func (c *Client) connection(ctx context.Context, kind channel) (*connection, error) {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil, ErrClosed
	}
	if conn := c.conns[kind]; conn != nil && conn.alive() {
		c.mu.Unlock()
		return conn, nil
	}
	address := c.target()
	c.mu.Unlock()

	dialed, err := dial(ctx, address, c.config)
	if err != nil {
		c.forget(address)
		return nil, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		dialed.close(ErrClosed)
		return nil, ErrClosed
	}
	if existing := c.conns[kind]; existing != nil && existing.alive() {
		dialed.close(ErrClosed)
		return existing, nil
	}
	c.conns[kind] = dialed
	return dialed, nil
}

func (c *Client) forget(address string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.leader == address {
		c.leader = ""
	}
}

func (c *Client) follow(kind channel, used *connection, leader string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.conns[kind] == used {
		c.conns[kind] = nil
	}
	if leader != "" || c.leader == used.address {
		c.leader = leader
	}
	used.retire()
}

func (c *Client) once(ctx context.Context, kind channel, timeout time.Duration, request wire.Request, response wire.Message) error {
	conn, err := c.connection(ctx, kind)
	if err != nil {
		return err
	}
	attempt, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	err = conn.roundTrip(attempt, request, response)
	if err == nil || ctx.Err() != nil {
		return err
	}
	failure, ok := errors.AsType[*wire.Error](err)
	switch {
	case !ok:
		c.follow(kind, conn, "")
		conn.close(err)
	case failure.Code == wire.CodeNotLeader:
		c.follow(kind, conn, failure.Leader)
	}
	return err
}

func retriable(err error) bool {
	if errors.Is(err, ErrClosed) {
		return false
	}
	failure, ok := errors.AsType[*wire.Error](err)
	return !ok || failure.Retriable()
}

func uncertain(err error) bool {
	failure, ok := errors.AsType[*wire.Error](err)
	return !ok || failure.Code == wire.CodeUncertain
}

func (c *Client) do(ctx context.Context, kind channel, request wire.Request, response wire.Message) (bool, error) {
	return c.retry(ctx, func() error { return c.once(ctx, kind, c.config.RequestTimeout, request, response) })
}

func (c *Client) retry(ctx context.Context, attempt func() error) (bool, error) {
	mayHaveApplied := false
	for backoff := minBackoff; ; backoff = min(backoff*2, maxBackoff) {
		err := attempt()
		if err == nil || !retriable(err) {
			return mayHaveApplied, err
		}
		mayHaveApplied = mayHaveApplied || uncertain(err)
		if sleepErr := sleep(ctx, backoff/2+rand.N(backoff/2)); sleepErr != nil {
			return mayHaveApplied, fmt.Errorf("%w: last attempt: %w", sleepErr, err)
		}
	}
}

func sleep(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
