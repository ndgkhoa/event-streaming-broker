package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"time"

	"github.com/ndgkhoa/event-streaming-broker/client"
	"github.com/ndgkhoa/event-streaming-broker/internal/app"
)

const closeTimeout = 10 * time.Second

type connectFlags struct {
	Addresses []string     `help:"Broker addresses." env:"BROKER_ADDRESSES" default:"127.0.0.1:7001"`
	TLS       app.TLSFiles `embed:"" prefix:"tls-"`
}

func (f connectFlags) connect() (*client.Client, error) {
	_, tlsConfig, err := f.TLS.Load()
	if err != nil {
		return nil, err
	}
	return client.New(client.Config{Addresses: f.Addresses, TLS: tlsConfig})
}

type topicCommand struct {
	Create topicCreateCommand `cmd:"" help:"Create a topic."`
	Delete topicDeleteCommand `cmd:"" help:"Delete a topic and its messages."`
	List   topicListCommand   `cmd:"" help:"List topics."`
}

type topicCreateCommand struct {
	connectFlags
	Name       string        `arg:""`
	Partitions uint32        `default:"3"`
	Timeout    time.Duration `default:"15s"`
}

func (c *topicCreateCommand) Run(ctx context.Context) error {
	return withClient(ctx, c.connectFlags, c.Timeout, func(ctx context.Context, cl *client.Client) error {
		return cl.CreateTopic(ctx, c.Name, c.Partitions)
	})
}

type topicDeleteCommand struct {
	connectFlags
	Name    string        `arg:""`
	Timeout time.Duration `default:"15s"`
}

func (c *topicDeleteCommand) Run(ctx context.Context) error {
	return withClient(ctx, c.connectFlags, c.Timeout, func(ctx context.Context, cl *client.Client) error {
		return cl.DeleteTopic(ctx, c.Name)
	})
}

type topicListCommand struct {
	connectFlags
	Timeout time.Duration `default:"15s"`
}

func (c *topicListCommand) Run(ctx context.Context, std streams) error {
	return withClient(ctx, c.connectFlags, c.Timeout, func(ctx context.Context, cl *client.Client) error {
		topics, err := cl.Topics(ctx)
		for _, topic := range topics {
			if _, err := fmt.Fprintf(std.out, "%s\t%d\n", topic.Name, topic.Partitions); err != nil {
				return err
			}
		}
		return err
	})
}

func withClient(ctx context.Context, flags connectFlags, timeout time.Duration, run func(context.Context, *client.Client) error) error {
	cl, err := flags.connect()
	if err != nil {
		return err
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	return run(ctx, cl)
}

type produceCommand struct {
	connectFlags
	Topic        string `arg:""`
	KeySeparator string `help:"Split each line into key and value at this text."`
}

func (c *produceCommand) Run(ctx context.Context, std streams) error {
	cl, err := c.connect()
	if err != nil {
		return err
	}
	defer cl.Close()
	producer := cl.NewProducer(client.ProducerConfig{})
	acks := make(chan *client.Ack, 4096)
	result := make(chan error, 1)
	go func() {
		var failures []error
		for ack := range acks {
			if _, _, err := ack.Wait(context.WithoutCancel(ctx)); err != nil && len(failures) == 0 {
				failures = append(failures, err)
			}
		}
		result <- errors.Join(failures...)
	}()

	err = c.sendLines(ctx, std.in, producer, acks)
	close(acks)
	closeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), closeTimeout)
	defer cancel()
	return errors.Join(err, producer.Close(closeCtx), <-result)
}

func (c *produceCommand) sendLines(ctx context.Context, input io.Reader, producer *client.Producer, acks chan<- *client.Ack) error {
	lines := bufio.NewScanner(input)
	lines.Buffer(make([]byte, 64<<10), maxBatchLimit)
	for lines.Scan() {
		record := client.Record{Value: []byte(lines.Text())}
		if c.KeySeparator != "" {
			if key, value, ok := strings.Cut(lines.Text(), c.KeySeparator); ok {
				record.Key, record.Value = []byte(key), []byte(value)
			}
		}
		ack, err := producer.Send(ctx, c.Topic, record)
		if err != nil {
			return err
		}
		acks <- ack
	}
	return lines.Err()
}

type consumeCommand struct {
	connectFlags
	Topics []string `arg:""`
	Group  string   `required:"" help:"Consumer group."`
	Latest bool     `help:"Start at the end when the group has no committed offset."`
}

func (c *consumeCommand) Run(ctx context.Context, std streams) error {
	cl, err := c.connect()
	if err != nil {
		return err
	}
	defer cl.Close()
	config := client.ConsumerConfig{
		Group: c.Group, Topics: c.Topics,
		Logger: slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn})),
	}
	if c.Latest {
		config.Start = client.StartLatest
	}
	consumer, err := cl.NewConsumer(config)
	if err != nil {
		return err
	}
	err = printMessages(ctx, std.out, consumer)
	closeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), closeTimeout)
	defer cancel()
	return errors.Join(err, consumer.Close(closeCtx))
}

func printMessages(ctx context.Context, out io.Writer, consumer *client.Consumer) error {
	for {
		messages, err := consumer.Poll(ctx)
		if ctx.Err() != nil {
			return nil
		}
		if err != nil {
			return err
		}
		for _, m := range messages {
			if _, err := fmt.Fprintf(out, "%s\t%d\t%d\t%s\t%s\n", m.Topic, m.Partition, m.Offset, m.Key, m.Value); err != nil {
				return err
			}
		}
		if err := consumer.Commit(context.WithoutCancel(ctx)); err != nil && !errors.Is(err, client.ErrRebalanced) {
			return err
		}
	}
}
