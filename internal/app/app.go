package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/ndgkhoa/event-streaming-broker/internal/admin"
	"github.com/ndgkhoa/event-streaming-broker/internal/cluster"
	"github.com/ndgkhoa/event-streaming-broker/internal/server"
)

type Config struct {
	Cluster         cluster.Config
	Server          server.Config
	ClientBind      string
	AdminBind       string
	ShutdownTimeout time.Duration
	Logger          *slog.Logger
}

func Run(ctx context.Context, config Config) (err error) {
	clientListener, err := server.Listen(config.ClientBind, config.Cluster.ServerTLS)
	if err != nil {
		return fmt.Errorf("listen for clients: %w", err)
	}
	defer closeQuietly(clientListener)
	adminListener, err := net.Listen("tcp", config.AdminBind)
	if err != nil {
		return fmt.Errorf("listen for admin: %w", err)
	}
	defer closeQuietly(adminListener)
	node, err := cluster.Open(config.Cluster)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, node.Close()) }()

	metrics := admin.NewMetrics(node)
	config.Server.Observe = metrics.ObserveRequest
	config.Server.ObserveConnection = metrics.ObserveConnection
	config.Server.ObserveProducedBytes = metrics.ObserveProduced
	config.Server.ObserveFetchedBytes = metrics.ObserveFetched
	clients := server.New(node, config.Server)
	administration := admin.NewServer(node, metrics)

	tasks, taskCtx := errgroup.WithContext(ctx)
	tasks.Go(func() error { return clients.Serve(clientListener) })
	tasks.Go(func() error {
		if err := administration.Serve(adminListener); !errors.Is(err, http.ErrServerClosed) {
			return err
		}
		return nil
	})
	tasks.Go(func() error {
		select {
		case err := <-node.Failed():
			return fmt.Errorf("node failed: %w", err)
		case <-taskCtx.Done():
			return nil
		}
	})
	tasks.Go(func() error {
		<-taskCtx.Done()
		config.Logger.Info("shutting down")
		stopCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), config.ShutdownTimeout)
		defer cancel()
		if err := node.StepDown(); err != nil {
			config.Logger.Warn("leadership transfer failed", "error", err)
		}
		return errors.Join(clients.Shutdown(stopCtx), administration.Shutdown(stopCtx))
	})
	config.Logger.Info("node started", "id", node.Self().ID,
		"clients", clientListener.Addr().String(), "admin", adminListener.Addr().String())
	return tasks.Wait()
}

func closeQuietly(listener net.Listener) { _ = listener.Close() }
