package cluster

import (
	"context"
	"errors"
	"time"

	"github.com/hashicorp/raft"
)

func (n *Node) enforceRetention(ctx context.Context) {
	ticker := time.NewTicker(n.config.RetentionInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := n.broker.EnforceRetention(n.config.Retention, time.Now()); err != nil {
				n.config.Logger.Error("retention failed", "error", err)
			}
		}
	}
}

func (n *Node) limitLogSize(ctx context.Context) {
	ticker := time.NewTicker(snapshotCheckPeriod)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if n.log.Written()-n.snapshottedAt.Load() < n.config.SnapshotLogBytes {
				continue
			}
			if err := n.Snapshot(); err != nil && !errors.Is(err, raft.ErrNothingNewToSnapshot) {
				n.config.Logger.Warn("snapshot failed", "error", err)
			}
		}
	}
}
