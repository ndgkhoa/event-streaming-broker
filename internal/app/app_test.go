package app_test

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"syscall"
	"testing"
	"time"

	"go.uber.org/goleak"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ndgkhoa/event-streaming-broker/client"
	"github.com/ndgkhoa/event-streaming-broker/internal/app"
	"github.com/ndgkhoa/event-streaming-broker/internal/cluster"
	"github.com/ndgkhoa/event-streaming-broker/internal/cluster/clustertest"
	"github.com/ndgkhoa/event-streaming-broker/internal/server"
)

func get(t *testing.T, address, path string) (int, string) {
	t.Helper()
	client := http.Client{Transport: &http.Transport{DisableKeepAlives: true}, Timeout: 5 * time.Second}
	response, err := client.Get("http://" + address + path)
	if err != nil {
		return 0, ""
	}
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	require.NoError(t, err)
	return response.StatusCode, string(body)
}

func TestRunServesUntilCancelled(t *testing.T) {
	defer goleak.VerifyNone(t)
	clientAddr, raftAddr, adminAddr := clustertest.FreeAddress(t), clustertest.FreeAddress(t), clustertest.FreeAddress(t)
	config := app.Config{
		Cluster: cluster.Config{
			NodeID: "n1", DataDir: t.TempDir(), RaftBind: raftAddr, ElectionTimeout: 100 * time.Millisecond,
			Peers: []cluster.Peer{{ID: "n1", RaftAddr: raftAddr, ClientAddr: clientAddr}},
		},
		Server: server.DefaultConfig(), ClientBind: clientAddr, AdminBind: adminAddr,
		ShutdownTimeout: 5 * time.Second, Logger: slog.New(slog.DiscardHandler),
	}

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- app.Run(ctx, config) }()
	clustertest.Eventually(t, "the node to be ready", func() bool {
		status, _ := get(t, adminAddr, "/readyz")
		return status == http.StatusOK
	})

	c, err := client.New(client.Config{Addresses: []string{clientAddr}})
	require.NoError(t, err)
	require.NoError(t, c.CreateTopic(ctx, "orders", 2))

	_, metrics := get(t, adminAddr, "/metrics")
	for _, want := range []string{
		"broker_serving_leader 1", "broker_connections 1", `broker_partition_next_offset{partition="1",topic="orders"} 0`,
		`broker_request_duration_seconds_count{api="create_topic",outcome="ok"} 1`,
	} {
		assert.Contains(t, metrics, want)
	}

	require.NoError(t, c.Close())
	assert.ErrorIs(t, app.Run(ctx, config), syscall.EADDRINUSE, "started twice on the same address")

	cancel()
	require.NoError(t, <-result, "shutdown")
}
