package e2e

import (
	"net/http/httptest"
	"testing"
	"time"

	"github.com/Shopify/toxiproxy/v2"
	toxiclient "github.com/Shopify/toxiproxy/v2/client"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"

	"github.com/ndgkhoa/event-streaming-broker/client"
	"github.com/ndgkhoa/event-streaming-broker/internal/cluster"
	"github.com/ndgkhoa/event-streaming-broker/internal/cluster/clustertest"
)

const replies = "downstream"

type proxies struct {
	t      *testing.T
	client *toxiclient.Client
}

func startProxies(t *testing.T) *proxies {
	t.Helper()
	api := toxiproxy.NewServer(toxiproxy.NewMetricsContainer(prometheus.NewRegistry()), zerolog.Nop())
	listener := httptest.NewServer(api.Routes())
	t.Cleanup(listener.Close)
	return &proxies{t: t, client: toxiclient.NewClient(listener.URL)}
}

func (p *proxies) add(name, listen, upstream string) *toxiclient.Proxy {
	p.t.Helper()
	proxy, err := p.client.CreateProxy(name, listen, upstream)
	require.NoError(p.t, err)
	p.t.Cleanup(func() { _ = proxy.Delete() })
	return proxy
}

func (p *proxies) betweenNodes(size int) (*harness, map[string]*toxiclient.Proxy) {
	p.t.Helper()
	links := map[string]*toxiclient.Proxy{}
	h := start(p.t, size, func(config *cluster.Config) {
		for _, peer := range config.Peers {
			if peer.ID == config.NodeID {
				config.RaftBind = clustertest.FreeAddress(p.t)
				links[peer.ID] = p.add(peer.ID, peer.RaftAddr, config.RaftBind)
			}
		}
	})
	return h, links
}

func dropReplies(t *testing.T, proxy *toxiclient.Proxy) (restore func()) {
	t.Helper()
	toxic, err := proxy.AddToxic("", "timeout", replies, 1, toxiclient.Attributes{"timeout": 0})
	require.NoError(t, err)
	return func() { require.NoError(t, proxy.RemoveToxic(toxic.Name)) }
}

func requireStoredInOrder(t *testing.T, c *client.Client, count int) {
	t.Helper()
	messages := readPartition(t, c, "orders", 0)
	require.Len(t, messages, count)
	for i, m := range messages {
		require.Equal(t, string(value(i)), string(m.Value), "offset %d", i)
	}
}

func TestRetryAfterLostReplyIsStoredOnce(t *testing.T) {
	network := startProxies(t)
	h := start(t, 1, nil)
	h.stopServer("n1")
	upstream := clustertest.FreeAddress(t)
	proxy := network.add("clients", h.Peers[0].ClientAddr, upstream)
	h.serveAt("n1", upstream)
	c, ctx := h.client(), clustertest.Within(t, testTimeout)
	require.NoError(t, c.CreateTopic(ctx, "orders", 1))
	_, partition, err := h.Nodes["n1"].Broker().Partition("orders", 0)
	require.NoError(t, err)
	producer := c.NewProducer(client.ProducerConfig{})
	const rounds = 5

	for i := range rounds {
		restore := dropReplies(t, proxy)
		ack, err := producer.SendTo(ctx, "orders", 0, client.Record{Value: value(i)})
		require.NoError(t, err)
		clustertest.Eventually(t, "the message to be stored", func() bool { return partition.Next() == uint64(i+1) })
		restore()
		_, offset, err := ack.Wait(ctx)
		require.NoError(t, err)
		require.Equal(t, uint64(i), offset)
	}

	require.NoError(t, producer.Close(ctx))
	requireStoredInOrder(t, c, rounds)
}

func TestLeaderThatHearsNoRepliesIsReplaced(t *testing.T) {
	h, links := startProxies(t).betweenNodes(3)
	c, ctx := h.client(), clustertest.Within(t, testTimeout)
	require.NoError(t, c.CreateTopic(ctx, "orders", 1))
	producer := c.NewProducer(client.ProducerConfig{})
	const total = 200
	old := h.Leader().Self().ID
	var restores []func()
	acks := make([]*client.Ack, total)

	for i := range total {
		if i == total/2 {
			for id, link := range links {
				if id != old {
					restores = append(restores, dropReplies(t, link))
				}
			}
		}
		ack, err := producer.Send(ctx, "orders", client.Record{Value: value(i)})
		require.NoError(t, err)
		acks[i] = ack
	}

	for i, ack := range acks {
		_, _, err := ack.Wait(ctx)
		require.NoError(t, err, "message %d", i)
	}

	h.Leader(old)
	for _, restore := range restores {
		restore()
	}

	require.NoError(t, producer.Close(ctx))
	requireStoredInOrder(t, c, total)
}

func TestAcknowledgementWaitsForSlowMajority(t *testing.T) {
	h, links := startProxies(t).betweenNodes(3)
	c, ctx := h.client(), clustertest.Within(t, testTimeout)
	require.NoError(t, c.CreateTopic(ctx, "orders", 1))
	const delay = 40 * time.Millisecond
	for _, link := range links {
		_, err := link.AddToxic("", "latency", replies, 1, toxiclient.Attributes{"latency": delay.Milliseconds()})
		require.NoError(t, err)
	}
	producer := c.NewProducer(client.ProducerConfig{})
	const total = 10

	for i := range total {
		started := time.Now()
		ack, err := producer.Send(ctx, "orders", client.Record{Value: value(i)})
		require.NoError(t, err)
		_, _, err = ack.Wait(ctx)
		require.NoError(t, err)
		require.GreaterOrEqual(t, time.Since(started), delay, "acknowledged before a follower could answer")
	}

	require.NoError(t, producer.Close(ctx))
	requireStoredInOrder(t, c, total)
}
