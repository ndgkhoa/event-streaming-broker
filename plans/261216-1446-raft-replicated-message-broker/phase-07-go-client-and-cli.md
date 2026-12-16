---
phase: 7
title: "Go client and CLI"
status: completed
priority: P1
dependencies: [6]
---
# Phase 7: Go client and CLI
## Overview
Public `client` package and the `broker` binary.
## Requirements
- Producer batches by size and linger, one batch in flight per partition, retries with the same sequence.
- Leader discovery and backoff with jitter.
- Consumer joins, heartbeats, fetches and commits.
- CLI: `serve`, `topic`, `produce`, `consume`, `bench`.
## Success Criteria
- [x] Failover is invisible to a producer within its delivery timeout
