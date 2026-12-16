package cluster_test

import (
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"go.uber.org/goleak"

	"github.com/stretchr/testify/require"

	"github.com/ndgkhoa/event-streaming-broker/internal/broker"
	"github.com/ndgkhoa/event-streaming-broker/internal/cluster"
	"github.com/ndgkhoa/event-streaming-broker/internal/cluster/clustertest"
	"github.com/ndgkhoa/event-streaming-broker/internal/record"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

func createTopic(t *testing.T, node *cluster.Node) *broker.Topic {
	t.Helper()
	_, err := node.Propose(broker.CreateTopic{Name: "orders", Partitions: 1})
	require.NoError(t, err)
	topic, err := node.Broker().Topic("orders")
	require.NoError(t, err)
	return topic
}

func produce(t *testing.T, node *cluster.Node, topicID uint64, from, count int) {
	t.Helper()
	for i := from; i < from+count; i++ {
		_, err := node.Propose(message(t, topicID, i))
		require.NoError(t, err, "produce %d", i)
	}
}

func message(t *testing.T, topicID uint64, i int) broker.Append {
	t.Helper()
	batch, err := record.Encode(0, 0, []record.Record{{Value: fmt.Appendf(nil, "message-%d", i)}})
	require.NoError(t, err)
	return broker.Append{TopicID: topicID, Batch: batch}
}

func requireMessages(t *testing.T, node *cluster.Node, count int) {
	t.Helper()
	clustertest.Eventually(t, fmt.Sprintf("%d messages on %s", count, node.Self().ID), func() bool {
		_, p, err := node.Broker().Partition("orders", 0)
		return err == nil && p.Next() == uint64(count)
	})
	_, p, err := node.Broker().Partition("orders", 0)
	require.NoError(t, err)
	for i := range count {
		frames, err := p.Read(uint64(i), 1)
		require.NoError(t, err)
		batch, err := record.Decode(frames[0].Payload)
		require.NoError(t, err)
		require.Equal(t, fmt.Sprintf("message-%d", i), string(batch.Records[0].Value), "%s offset %d", node.Self().ID, i)
	}
}

func TestSingleNodeRestart(t *testing.T) {
	c := clustertest.New(t, 1, nil)
	topic := createTopic(t, c.Leader())
	produce(t, c.Leader(), topic.ID, 0, 20)
	require.NoError(t, c.Leader().Snapshot())
	produce(t, c.Leader(), topic.ID, 20, 20)
	for range 3 {
		c.Stop("n1")
		c.Start("n1")
		requireMessages(t, c.Leader(), 40)
	}
}

func TestLeaderLossKeepsAcknowledgedMessages(t *testing.T) {
	c := clustertest.New(t, 3, nil)
	old := c.Leader()
	topic := createTopic(t, old)
	produce(t, old, topic.ID, 0, 50)
	c.Stop(old.Self().ID)
	produce(t, c.Leader(), topic.ID, 50, 50)
	c.Start(old.Self().ID)
	for _, node := range c.Nodes {
		requireMessages(t, node, 100)
	}
}

func TestIsolatedLeaderAcknowledgesNothing(t *testing.T) {
	c := clustertest.New(t, 3, nil)
	old := c.Leader()
	topic := createTopic(t, old)
	produce(t, old, topic.ID, 0, 10)
	c.Network.Isolate(old.Self().ID)
	_, err := old.Propose(message(t, topic.ID, 999))
	require.Error(t, err, "isolated leader acknowledged a write")
	require.True(t, errors.Is(err, cluster.ErrUncertain) || errors.Is(err, cluster.ErrNotLeader), "unexpected error: %v", err)
	produce(t, c.Leader(old.Self().ID), topic.ID, 10, 10)
	c.Network.Heal()
	for _, node := range c.Nodes {
		requireMessages(t, node, 20)
	}
}

func TestWipedFollowerRecoversFromSnapshot(t *testing.T) {
	c := clustertest.New(t, 3, func(config *cluster.Config) { config.TrailingEntries = 5 })
	leader := c.Leader()
	topic := createTopic(t, leader)
	produce(t, leader, topic.ID, 0, 30)
	var follower string
	for id := range c.Nodes {
		if id != leader.Self().ID {
			follower = id
		}
	}
	c.Stop(follower)
	require.NoError(t, os.RemoveAll(c.Dir(follower)))
	produce(t, leader, topic.ID, 30, 30)
	require.NoError(t, leader.Snapshot())
	produce(t, leader, topic.ID, 60, 10)
	requireMessages(t, c.Start(follower), 70)

	c.Stop(follower)
	requireMessages(t, c.Start(follower), 70)
}

func TestDeletedTopicSurvivesSnapshotTransfer(t *testing.T) {
	c := clustertest.New(t, 1, nil)
	topic := createTopic(t, c.Leader())
	produce(t, c.Leader(), topic.ID, 0, 5)
	require.NoError(t, c.Leader().Snapshot())
	_, err := c.Leader().Propose(broker.DeleteTopic{Name: "orders"})
	require.NoError(t, err)
	c.Stop("n1")
	node := c.Start("n1")
	c.Leader()
	_, err = node.Broker().Topic("orders")
	require.ErrorIs(t, err, broker.ErrUnknownTopic)
}

func TestGrowingLogTriggersSnapshot(t *testing.T) {
	c := clustertest.New(t, 1, func(config *cluster.Config) {
		config.SnapshotLogBytes, config.TrailingEntries, config.SegmentBytes = 4<<10, 1, 2<<10
	})
	topic := createTopic(t, c.Leader())
	produce(t, c.Leader(), topic.ID, 0, 200)
	clustertest.Eventually(t, "raft log to shrink", func() bool { return c.Leader().Status().LogBytes < 8<<10 })
}

func TestConfigRejectsUnknownNode(t *testing.T) {
	_, err := cluster.Open(cluster.Config{NodeID: "x", DataDir: t.TempDir()})
	require.Error(t, err, "opened a node missing from the peer list")
}

func TestDataDirectoryCannotBeSharedByTwoNodes(t *testing.T) {
	c := clustertest.New(t, 1, nil)
	topic := createTopic(t, c.Leader())
	produce(t, c.Leader(), topic.ID, 0, 10)
	_, err := cluster.Open(cluster.Config{
		NodeID: "n1", DataDir: c.Dir("n1"), Peers: c.Peers, RaftBind: "127.0.0.1:0",
	})
	require.Error(t, err, "opened a data directory that is in use")
	produce(t, c.Leader(), topic.ID, 10, 10)
	requireMessages(t, c.Leader(), 20)
}

func TestCloseReturnsWhileRequestsAreRunning(t *testing.T) {
	for range 20 {
		c := clustertest.New(t, 1, nil)
		node := c.Leader()
		topic := createTopic(t, node)
		command := message(t, topic.ID, 0)
		var callers sync.WaitGroup
		for range 64 {
			callers.Go(func() {
				for node.ConfirmLeadership() == nil {
					_, _ = node.Propose(command)
				}
			})
		}
		closed := make(chan struct{})
		go func() {
			c.Stop("n1")
			callers.Wait()
			close(closed)
		}()
		select {
		case <-closed:
		case <-time.After(10 * time.Second):
			require.FailNow(t, "closing the node hangs")
		}
	}
}
