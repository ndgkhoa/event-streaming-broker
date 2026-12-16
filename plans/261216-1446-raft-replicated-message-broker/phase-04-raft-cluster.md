---
phase: 4
title: "Raft cluster"
status: completed
priority: P1
dependencies: [3]
---
# Phase 4: Raft cluster
## Overview
`hashicorp/raft` wired to the storage engine, with snapshots and mTLS transport.
## Architecture
- `raftlog.Store` implements `LogStore` and `MonotonicLogStore`.
- `SnapshotStore` keeps manifests and expands them into a full stream on `Open`.
- `NoSnapshotRestoreOnStart`: local restore runs before Raft starts.
## Requirements
- Static membership. Every node bootstraps with the same configuration.
- A new leader serves only after a barrier.
- Snapshots are also triggered by Raft log bytes, not just entry count.
- If the Raft log ends before the snapshot, it is reset at startup.
- Shutdown transfers leadership first.
## Success Criteria
- [x] Three nodes survive loss of the leader
- [x] A wiped follower catches up through a snapshot
- [x] An isolated leader acknowledges nothing
## Risk Assessment
Raft retries a snapshot transfer if retention removes a segment during it.
