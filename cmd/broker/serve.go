package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/ndgkhoa/event-streaming-broker/internal/app"
	"github.com/ndgkhoa/event-streaming-broker/internal/cluster"
	"github.com/ndgkhoa/event-streaming-broker/internal/server"
	"github.com/ndgkhoa/event-streaming-broker/internal/storage"
)

type peerFlag cluster.Peer

func (p *peerFlag) UnmarshalText(text []byte) error {
	id, addresses, ok := strings.Cut(string(text), "=")
	raftAddr, clientAddr, both := strings.Cut(addresses, "/")
	if !ok || !both {
		return fmt.Errorf("peer %q is not in the form id=raft-host:port/client-host:port", text)
	}
	*p = peerFlag{ID: id, RaftAddr: raftAddr, ClientAddr: clientAddr}
	return nil
}

type serveCommand struct {
	ID        string     `help:"Id of this node." env:"BROKER_ID" default:"n1"`
	DataDir   string     `help:"Data directory." env:"BROKER_DATA_DIR" default:"data"`
	Peers     []peerFlag `help:"Every node, as id=raft-host:port/client-host:port." env:"BROKER_PEERS" default:"n1=127.0.0.1:7101/127.0.0.1:7001"`
	Bind      string     `help:"Address for clients." env:"BROKER_BIND" default:"127.0.0.1:7001"`
	RaftBind  string     `help:"Address for other nodes." env:"BROKER_RAFT_BIND" default:"127.0.0.1:7101"`
	AdminBind string     `help:"Address for health, metrics and profiles." env:"BROKER_ADMIN_BIND" default:"127.0.0.1:7201"`

	SegmentBytes    int64         `help:"Segment size." env:"BROKER_SEGMENT_BYTES" default:"67108864"`
	RetentionBytes  int64         `help:"Bytes kept per partition, 0 for no limit." env:"BROKER_RETENTION_BYTES" default:"0"`
	RetentionAge    time.Duration `help:"Age after which segments are removed, 0 for no limit." env:"BROKER_RETENTION_AGE" default:"168h"`
	ElectionTimeout time.Duration `help:"Silence after which a new leader is elected." env:"BROKER_ELECTION_TIMEOUT" default:"1s"`
	MaxBatchBytes   int           `help:"Largest accepted batch." env:"BROKER_MAX_BATCH_BYTES" default:"1048576"`
	MaxConnections  int           `help:"Client connection limit." env:"BROKER_MAX_CONNECTIONS" default:"1024"`
	ShutdownTimeout time.Duration `help:"Time allowed to finish requests on shutdown." env:"BROKER_SHUTDOWN_TIMEOUT" default:"20s"`
	LogLevel        slog.Level    `help:"debug, info, warn or error." env:"BROKER_LOG_LEVEL" default:"info"`

	TLS app.TLSFiles `embed:"" prefix:"tls-"`
}

const maxBatchLimit = 16 << 20

func (c *serveCommand) Validate() error {
	if c.MaxBatchBytes < 1024 || c.MaxBatchBytes > maxBatchLimit {
		return fmt.Errorf("--max-batch-bytes must be between 1024 and %d", maxBatchLimit)
	}
	if c.SegmentBytes < int64(c.MaxBatchBytes) {
		return errors.New("--segment-bytes must not be smaller than --max-batch-bytes")
	}
	if c.ElectionTimeout < 50*time.Millisecond {
		return errors.New("--election-timeout must be at least 50ms")
	}
	if c.MaxConnections < 1 {
		return errors.New("--max-connections must be positive")
	}
	return nil
}

func (c *serveCommand) Run(ctx context.Context) error {
	logger := slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: c.LogLevel})).With("node", c.ID)
	serverTLS, clientTLS, err := c.TLS.Load()
	if err != nil {
		return err
	}
	clusterConfig := cluster.Config{
		NodeID: c.ID, DataDir: c.DataDir, RaftBind: c.RaftBind, ServerTLS: serverTLS, ClientTLS: clientTLS,
		SegmentBytes: c.SegmentBytes, ElectionTimeout: c.ElectionTimeout, Logger: logger,
		Retention: storage.Retention{MaxBytes: c.RetentionBytes, MaxAge: c.RetentionAge},
	}
	for _, peer := range c.Peers {
		clusterConfig.Peers = append(clusterConfig.Peers, cluster.Peer(peer))
	}
	serverConfig := server.DefaultConfig()
	serverConfig.Logger = logger
	serverConfig.MaxBatchBytes = c.MaxBatchBytes
	serverConfig.MaxConnections = c.MaxConnections
	return app.Run(ctx, app.Config{
		Cluster: clusterConfig, Server: serverConfig, ClientBind: c.Bind, AdminBind: c.AdminBind,
		ShutdownTimeout: c.ShutdownTimeout, Logger: logger,
	})
}

type healthcheckCommand struct {
	URL string `help:"Readiness endpoint." default:"http://127.0.0.1:7201/readyz"`
}

func (c *healthcheckCommand) Run(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, c.URL, nil)
	if err != nil {
		return err
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return fmt.Errorf("node is not ready: %s", response.Status)
	}
	return nil
}
