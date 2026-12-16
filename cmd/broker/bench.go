package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"sync"
	"time"

	"github.com/ndgkhoa/event-streaming-broker/client"
)

type benchCommand struct {
	connectFlags
	Topic      string        `default:"bench" help:"Topic, created when missing."`
	Partitions uint32        `default:"6"`
	Size       int           `default:"1024" help:"Message size in bytes."`
	Producers  int           `default:"4" help:"Concurrent producers, each with its own connection."`
	InFlight   int           `default:"256" help:"Unacknowledged messages per producer."`
	Linger     time.Duration `default:"1ms"`
	Duration   time.Duration `default:"15s"`
}

func (c *benchCommand) Validate() error {
	if c.Size < 1 || c.Producers < 1 || c.InFlight < 1 {
		return errors.New("size, producers and in-flight must be positive")
	}
	return nil
}

func (c *benchCommand) Run(ctx context.Context, std streams) error {
	err := withClient(ctx, c.connectFlags, closeTimeout, func(ctx context.Context, cl *client.Client) error {
		return cl.CreateTopic(ctx, c.Topic, c.Partitions)
	})
	if err != nil && !errors.Is(err, client.ErrTopicExists) {
		return err
	}
	runCtx, cancel := context.WithTimeout(ctx, c.Duration)
	defer cancel()
	results := make([]benchResult, c.Producers)
	failures := make([]error, c.Producers)
	var group sync.WaitGroup
	started := time.Now()
	for i := range c.Producers {
		group.Go(func() { results[i], failures[i] = c.produce(runCtx) })
	}
	group.Wait()
	elapsed := time.Since(started)
	var total benchResult
	for _, result := range results {
		total.latencies = append(total.latencies, result.latencies...)
		total.longestGap = max(total.longestGap, result.longestGap)
	}
	return errors.Join(append(failures, c.report(std.out, total, elapsed))...)
}

type benchResult struct {
	latencies  []time.Duration
	longestGap time.Duration
}

type sentMessage struct {
	ack *client.Ack
	at  time.Time
}

func (c *benchCommand) produce(ctx context.Context) (benchResult, error) {
	cl, err := c.connect()
	if err != nil {
		return benchResult{}, err
	}
	defer cl.Close()
	producer := cl.NewProducer(client.ProducerConfig{Linger: c.Linger})
	pending := make(chan sentMessage, c.InFlight)
	var result benchResult
	var ackErr error
	var collector sync.WaitGroup
	collector.Go(func() { result, ackErr = collectAcks(context.WithoutCancel(ctx), pending) })
	sendErr := c.send(ctx, producer, pending)
	close(pending)
	closeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
	defer cancel()
	closeErr := producer.Close(closeCtx)
	collector.Wait()
	return result, errors.Join(sendErr, ackErr, closeErr)
}

func (c *benchCommand) send(ctx context.Context, producer *client.Producer, pending chan<- sentMessage) error {
	payload := make([]byte, c.Size)
	for ctx.Err() == nil {
		at := time.Now()
		ack, err := producer.Send(ctx, c.Topic, client.Record{Value: payload})
		if ctx.Err() != nil && err != nil {
			return nil
		}
		if err != nil {
			return err
		}
		pending <- sentMessage{ack: ack, at: at}
	}
	return nil
}

func collectAcks(ctx context.Context, pending <-chan sentMessage) (benchResult, error) {
	var result benchResult
	var failure error
	last := time.Now()
	for message := range pending {
		if _, _, err := message.ack.Wait(ctx); err != nil {
			failure = err
			continue
		}
		now := time.Now()
		result.latencies = append(result.latencies, now.Sub(message.at))
		result.longestGap = max(result.longestGap, now.Sub(last))
		last = now
	}
	return result, failure
}

func (c *benchCommand) report(out io.Writer, result benchResult, elapsed time.Duration) error {
	latencies := result.latencies
	if len(latencies) == 0 {
		_, err := fmt.Fprintln(out, "no message was acknowledged")
		return err
	}
	slices.Sort(latencies)
	quantile := func(q float64) time.Duration {
		return latencies[int(q*float64(len(latencies)-1))].Round(10 * time.Microsecond)
	}
	rate := float64(len(latencies)) / elapsed.Seconds()
	_, err := fmt.Fprintf(out, `messages    %d
throughput  %.0f msg/s, %.1f MiB/s
latency     p50 %v, p99 %v, p99.9 %v, max %v
longest gap %v without an acknowledgement
`, len(latencies), rate, rate*float64(c.Size)/(1<<20),
		quantile(0.5), quantile(0.99), quantile(0.999), quantile(1), result.longestGap.Round(time.Millisecond))
	return err
}
