---
title: "Raft-replicated message broker in Go"
description: "Partitioned log broker with a custom storage engine, binary TCP protocol, consumer groups and three-node replication"
status: completed
priority: P1
created: 2026-12-16
---

# Raft-replicated message broker

Name: `event-streaming-broker`. Module: `github.com/ndgkhoa/event-streaming-broker`. Go 1.27.

## Guarantees
- A produce is acknowledged after a quorum has fsynced it and the leader has applied it.
- Order is kept per partition. Delivery to consumers is at-least-once.
- A producer retry with the same id and sequence is stored once.
- Loss of one node out of three keeps the cluster writable.

## Phases
| # | Phase | Status |
|---|---|---|
| 1 | [Project foundation](phase-01-project-foundation.md) | completed |
| 2 | [Storage engine](phase-02-storage-engine.md) | completed |
| 3 | [Replicated state machine](phase-03-replicated-state-machine.md) | completed |
| 4 | [Raft cluster](phase-04-raft-cluster.md) | completed |
| 5 | [Wire protocol and server](phase-05-wire-protocol-and-server.md) | completed |
| 6 | [Consumer groups](phase-06-consumer-groups.md) | completed |
| 7 | [Go client and CLI](phase-07-go-client-and-cli.md) | completed |
| 8 | [Fault tests and benchmarks](phase-08-fault-tests-and-benchmarks.md) | completed |
| 9 | [Operations and release](phase-09-operations-and-release.md) | completed |

## Decisions
| Decision | Reason | Rejected |
|---|---|---|
| Every write goes through Raft, one node is a cluster of one | One code path to test | Separate single-node mode |
| One Raft group for the cluster | Simple and correct; write throughput does not scale with nodes | Raft group per partition |
| Storage engine backs both partitions and the Raft log | One crash-safety implementation | `raft-wal` |
| `raft-boltdb` for term and vote only | Tiny, critical data on a proven store | Custom stable store |
| Snapshot stores metadata and partition end offsets | Copying every message per snapshot is wasteful | Full data in each snapshot |
| Message data is streamed only to a follower that needs a snapshot | Same | - |
| Deleted topics keep their files until a later snapshot | The previous snapshot still refers to them | Delete at once |
| Assignment is computed by the broker, changes are seen on heartbeat | No join barrier | Stop-and-rejoin rebalance |
| Generation carries the Raft term, commits are fenced in the state machine | Old members cannot move offsets back after failover | In-memory check only |
| Network faults: test `StreamLayer` for full cuts, Toxiproxy for lost replies, one-way failures and latency | Each covers what the other cannot | Only one of them |
| testify for assertions, only in tests | Asked for by the owner, common in Go projects | stdlib `testing` only |

## Dependencies
`hashicorp/raft` 1.8.0, `raft-boltdb/v2` 2.4.2, `go-hclog` 1.6.3, `alecthomas/kong` 1.17.0, `prometheus/client_golang` 1.25.0, `golang.org/x/sync` 0.25.0. Tests: `rapid` 1.3.0, `goleak` 1.3.0, `porcupine` 1.3.1.

## Out of scope
Transactions, log compaction by key, compression, ACLs, dynamic membership, partition-level leaders, OpenTelemetry. The batch format reserves an attributes byte and per-record headers for later.
