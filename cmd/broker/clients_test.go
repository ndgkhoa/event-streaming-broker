package main

import (
	"bytes"
	"context"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/alecthomas/kong"
	"github.com/stretchr/testify/require"

	"github.com/ndgkhoa/event-streaming-broker/client"
	"github.com/ndgkhoa/event-streaming-broker/internal/cluster/clustertest"
)

type output struct {
	mu     sync.Mutex
	buffer bytes.Buffer
}

func (o *output) Write(data []byte) (int, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.buffer.Write(data)
}

func (o *output) String() string {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.buffer.String()
}

type brokenOutput struct{}

func (brokenOutput) Write([]byte) (int, error) { return 0, io.ErrClosedPipe }

func run(ctx context.Context, input string, out io.Writer, arguments ...string) error {
	parser, err := kong.New(&cli{}, options(ctx, streams{in: strings.NewReader(input), out: out})...)
	if err != nil {
		return err
	}
	parsed, err := parser.Parse(arguments)
	if err != nil {
		return err
	}
	return parsed.Run()
}

func startBroker(t *testing.T) (address string) {
	t.Helper()
	address = clustertest.FreeAddress(t)
	raft, admin := clustertest.FreeAddress(t), clustertest.FreeAddress(t)
	ctx, stop := context.WithCancel(context.Background())
	result := make(chan error, 1)
	go func() {
		result <- run(ctx, "", io.Discard, "serve", "--data-dir", t.TempDir(), "--bind", address, "--raft-bind", raft,
			"--admin-bind", admin, "--peers", "n1="+raft+"/"+address, "--election-timeout", "100ms", "--log-level", "error")
	}()
	t.Cleanup(func() {
		stop()
		require.NoError(t, <-result, "stop the broker")
	})
	clustertest.Eventually(t, "the broker to be ready", func() bool {
		return run(ctx, "", io.Discard, "healthcheck", "--url", "http://"+admin+"/readyz") == nil
	})
	return address
}

func TestTopicCommands(t *testing.T) {
	address := startBroker(t)
	ctx := clustertest.Within(t, 30*time.Second)
	list := func() string {
		var out output
		require.NoError(t, run(ctx, "", &out, "topic", "list", "--addresses", address))
		return out.String()
	}

	require.NoError(t, run(ctx, "", io.Discard, "topic", "create", "orders", "--partitions", "2", "--addresses", address))
	require.Equal(t, "orders\t2\n", list())
	err := run(ctx, "", io.Discard, "topic", "create", "orders", "--addresses", address)
	require.ErrorIs(t, err, client.ErrTopicExists)

	require.NoError(t, run(ctx, "", io.Discard, "topic", "delete", "orders", "--addresses", address))
	require.Empty(t, list())
}

func TestProduceThenConsume(t *testing.T) {
	address := startBroker(t)
	ctx := clustertest.Within(t, 30*time.Second)
	require.NoError(t, run(ctx, "", io.Discard, "topic", "create", "orders", "--partitions", "1", "--addresses", address))

	input := "user-1:hello\nno key\n"
	require.NoError(t, run(ctx, input, io.Discard, "produce", "orders", "--key-separator", ":", "--addresses", address))

	var out output
	consuming, stop := context.WithCancel(ctx)
	defer stop()
	result := make(chan error, 1)
	go func() {
		result <- run(consuming, "", &out, "consume", "orders", "--group", "billing", "--addresses", address)
	}()
	want := "orders\t0\t0\tuser-1\thello\norders\t0\t1\t\tno key\n"
	clustertest.Eventually(t, "both messages", func() bool { return len(out.String()) >= len(want) })
	stop()
	require.NoError(t, <-result)
	require.Equal(t, want, out.String())
}

func TestConsumeDoesNotCommitWhatItCouldNotPrint(t *testing.T) {
	address := startBroker(t)
	ctx := clustertest.Within(t, 30*time.Second)
	require.NoError(t, run(ctx, "", io.Discard, "topic", "create", "orders", "--partitions", "1", "--addresses", address))
	require.NoError(t, run(ctx, "hello\n", io.Discard, "produce", "orders", "--addresses", address))

	consume := []string{"consume", "orders", "--group", "billing", "--addresses", address}
	require.ErrorIs(t, run(ctx, "", brokenOutput{}, consume...), io.ErrClosedPipe)

	var out output
	consuming, stop := context.WithCancel(ctx)
	defer stop()
	result := make(chan error, 1)
	go func() { result <- run(consuming, "", &out, consume...) }()
	clustertest.Eventually(t, "the message to come again", func() bool { return strings.Contains(out.String(), "hello") })
	stop()
	require.NoError(t, <-result)
}

func TestBenchReportsResults(t *testing.T) {
	address := startBroker(t)
	ctx := clustertest.Within(t, 30*time.Second)

	var out output
	require.NoError(t, run(ctx, "", &out, "bench", "--duration", "200ms", "--producers", "1", "--addresses", address))

	require.Contains(t, out.String(), "throughput")
	require.Contains(t, out.String(), "p99")
}
