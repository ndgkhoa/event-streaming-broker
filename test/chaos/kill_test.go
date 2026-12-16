package chaos

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ndgkhoa/event-streaming-broker/client"
	"github.com/ndgkhoa/event-streaming-broker/internal/cluster/clustertest"
)

func duration(t *testing.T) time.Duration {
	t.Helper()
	if configured := os.Getenv("BROKER_CHAOS_DURATION"); configured != "" {
		d, err := time.ParseDuration(configured)
		require.NoError(t, err)
		return d
	}
	return 12 * time.Second
}

func TestKilledProcessesLoseNothing(t *testing.T) {
	c := startProcesses(t, 3)
	length := duration(t)
	ctx, cancel := context.WithTimeout(context.Background(), length+90*time.Second)
	defer cancel()
	require.NoError(t, c.client().CreateTopic(ctx, "orders", 2))
	w := c.startWorkload(ctx, 3)
	kills := 0
	for deadline := time.Now().Add(length); time.Now().Before(deadline); kills++ {
		c.waitReady()
		time.Sleep(rand.N(800 * time.Millisecond))
		victims := []*process{c.members[rand.IntN(3)]}
		if leader := c.leader(); leader != nil && kills%4 != 3 {
			victims = []*process{leader}
		}
		if kills%4 == 2 {
			victims = c.members
		}
		for _, p := range victims {
			c.kill(p)
		}
		time.Sleep(rand.N(500 * time.Millisecond))
		for _, p := range victims {
			c.start(p)
		}
	}
	c.waitReady()
	w.finish(t)
	c.verify(ctx, w)
	t.Logf("%d rounds of SIGKILL", kills)
}

func TestRollingRestartLosesNothing(t *testing.T) {
	c := startProcesses(t, 3)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	require.NoError(t, c.client().CreateTopic(ctx, "orders", 2))
	w := c.startWorkload(ctx, 3)
	for _, p := range c.members {
		c.waitReady()
		time.Sleep(300 * time.Millisecond)
		c.stop(p)
		c.start(p)
	}
	c.waitReady()
	w.finish(t)
	c.verify(ctx, w)
}

func TestResumedLeaderDoesNotRejectNewOffsets(t *testing.T) {
	c := startProcesses(t, 3)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	cluster := c.client()
	require.NoError(t, cluster.CreateTopic(ctx, "orders", 1))
	for round := range 3 {
		c.waitReady()
		paused := c.leader()
		stale, err := client.New(client.Config{Addresses: []string{paused.client}, RequestTimeout: 5 * time.Second})
		require.NoError(t, err)
		_, err = stale.Fetch(ctx, "orders", 0, 0, client.FetchOptions{})
		require.NoError(t, err)
		c.signal(paused, syscall.SIGSTOP)
		clustertest.Eventually(t, "another leader", func() bool { return c.leader(paused) != nil })
		producer := cluster.NewProducer(client.ProducerConfig{})
		var offset uint64
		for range 2 {
			ack, err := producer.Send(ctx, "orders", client.Record{Value: fmt.Append(nil, round)})
			require.NoError(t, err)
			_, offset, err = ack.Wait(ctx)
			require.NoError(t, err)
		}
		result := make(chan error, 1)
		go func() {
			messages, err := stale.Fetch(ctx, "orders", 0, offset, client.FetchOptions{MaxBytes: 1})
			if err == nil && len(messages) == 0 {
				err = errors.New("no message at an acknowledged offset")
			}
			result <- err
		}()
		time.Sleep(200 * time.Millisecond)
		c.signal(paused, syscall.SIGCONT)
		assert.NoError(t, <-result, "round %d: fetch from the resumed leader", round)
		require.NoError(t, errors.Join(producer.Close(ctx), stale.Close()))
	}
}

func TestFullDiskStopsNodeWithoutLosingData(t *testing.T) {
	c := startProcesses(t, 0)
	c.segmentBytes = "67108864"
	p := c.add()
	p.fileBlocks = 8192
	c.start(p)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	cl := c.client()
	require.NoError(t, cl.CreateTopic(ctx, "orders", 2))
	producer := cl.NewProducer(client.ProducerConfig{DeliveryTimeout: 2 * time.Second})
	acked := &workload{acked: map[string]bool{}}
	for i := 0; ; i++ {
		value := fmt.Sprintf("p0-%07d", i) + strings.Repeat("x", 100<<10)
		ack, err := producer.SendTo(ctx, "orders", 0, client.Record{Value: []byte(value)})
		require.NoError(t, err)
		if _, _, err := ack.Wait(ctx); err != nil {
			break
		}
		acked.acked[value] = true
	}
	require.Error(t, p.command.Wait())
	require.Equal(t, 1, p.command.ProcessState.ExitCode())
	p.fileBlocks = 0
	c.start(p)
	c.waitReady()
	c.verify(ctx, acked)
}
