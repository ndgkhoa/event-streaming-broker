package client_test

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/ndgkhoa/event-streaming-broker/client"
)

func Example() {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	c, err := client.New(client.Config{Addresses: []string{"127.0.0.1:7001"}})
	if err != nil {
		log.Panic(err)
	}
	defer c.Close()

	if err := c.CreateTopic(ctx, "orders", 3); err != nil && !errors.Is(err, client.ErrTopicExists) {
		log.Panic(err)
	}
	topics, err := c.Topics(ctx)
	if err != nil {
		log.Panic(err)
	}
	for _, topic := range topics {
		fmt.Println(topic.Name, topic.Partitions)
	}
}

func ExampleClient_NewProducer() {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	c, err := client.New(client.Config{Addresses: []string{"127.0.0.1:7001"}})
	if err != nil {
		log.Panic(err)
	}
	defer c.Close()

	producer := c.NewProducer(client.ProducerConfig{Linger: 5 * time.Millisecond})
	ack, err := producer.Send(ctx, "orders", client.Record{
		Key:     []byte("user-1"),
		Value:   []byte("order created"),
		Headers: []client.Header{{Key: "source", Value: []byte("checkout")}},
	})
	if err != nil {
		log.Panic(err)
	}
	partition, offset, err := ack.Wait(ctx)
	if err != nil {
		log.Panic(err)
	}
	fmt.Println("stored in partition", partition, "at offset", offset)

	if err := producer.Close(ctx); err != nil {
		log.Panic(err)
	}
}

func ExampleClient_NewConsumer() {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	c, err := client.New(client.Config{Addresses: []string{"127.0.0.1:7001"}})
	if err != nil {
		log.Panic(err)
	}
	defer c.Close()

	consumer, err := c.NewConsumer(client.ConsumerConfig{Group: "billing", Topics: []string{"orders"}})
	if err != nil {
		log.Panic(err)
	}
	defer consumer.Close(context.Background())

	for {
		messages, err := consumer.Poll(ctx)
		if errors.Is(err, context.DeadlineExceeded) {
			return
		}
		if err != nil {
			log.Panic(err)
		}
		for _, m := range messages {
			fmt.Printf("%s/%d@%d: %s\n", m.Topic, m.Partition, m.Offset, m.Value)
		}
		// ErrRebalanced means another member may receive these messages again.
		if err := consumer.Commit(ctx); err != nil && !errors.Is(err, client.ErrRebalanced) {
			log.Panic(err)
		}
	}
}
