# event-streaming-broker

![Go](https://img.shields.io/badge/Go-1.27-00ADD8?logo=go&logoColor=white&labelColor=black)
![Raft](https://img.shields.io/badge/Raft-hashicorp%2Fraft-844FBA?logo=hashicorp&logoColor=white&labelColor=black)
![Prometheus](https://img.shields.io/badge/Prometheus-Metrics-E6522C?logo=prometheus&logoColor=white&labelColor=black)
![Docker](https://img.shields.io/badge/Docker-Distroless-2496ED?logo=docker&logoColor=white&labelColor=black)
![GoReleaser](https://img.shields.io/badge/GoReleaser-Binaries-00ADD8?logo=goreleaser&logoColor=white&labelColor=black)
![Testify](https://img.shields.io/badge/Testify-Toxiproxy-5FA04E?logo=go&logoColor=white&labelColor=black)
![golangci-lint](https://img.shields.io/badge/golangci--lint-v2-60A5FA?logo=go&logoColor=white&labelColor=black)

[![CI](https://github.com/ndgkhoa/event-streaming-broker/actions/workflows/ci.yml/badge.svg)](https://github.com/ndgkhoa/event-streaming-broker/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/ndgkhoa/event-streaming-broker?sort=semver&label=release&color=orange)](https://github.com/ndgkhoa/event-streaming-broker/releases)
[![Go Reference](https://pkg.go.dev/badge/github.com/ndgkhoa/event-streaming-broker/client.svg)](https://pkg.go.dev/github.com/ndgkhoa/event-streaming-broker/client)
[![License](https://img.shields.io/badge/License-MIT-blue)](./LICENSE)

Replicated **event streaming broker** in Go — Kafka-style partitioned topics on a purpose-built append-only storage engine, Raft consensus across three nodes with an fsync before every acknowledgement, idempotent producers that make retries safe, consumer groups with automatic takeover, a binary TCP protocol secured by mutual TLS, and Prometheus metrics.

## Highlights

- **No acknowledged message is lost.** A message is acknowledged only after a majority of nodes has fsynced it.
- **Retries are stored once.** Producers number their batches, so an automatic retry after a lost reply does not create a duplicate.
- **Order is kept** within a partition.
- **At-least-once consumers.** Groups share partitions and take over from dead members. After a crash or a rebalance, messages read since the last commit are delivered again.
- **Survives losing a node.** Three nodes stay writable after one fails.

## Stack

- **Runtime:** Go 1.27 · one static binary
- **Replication:** hashicorp/raft · bbolt (term and vote only)
- **Storage:** own segmented log · CRC32C · fsync
- **Protocol / security:** binary over TCP · mTLS (TLS 1.3)
- **Observability:** Prometheus · `log/slog` · pprof
- **Testing:** testify · Toxiproxy · rapid · porcupine · goleak · Go fuzzing
- **Ops:** Docker (distroless) · Docker Compose · GitHub Actions · GoReleaser
- **Dev tooling:** golangci-lint · govulncheck · commitlint · Trivy

## Architecture

```
         producer                              consumer group
            │  messages                             ▲
            ▼                                       │  messages
  ┌─ Leader node ──────────────────────────────────────────────────┐
  │  TCP server ─► Raft ─► state machine ─► partitions on disk     │
  └────────────────────────────────┬───────────────────────────────┘
                                   │  copy every write
               ┌───────────────────┴───────────────────┐
               ▼                                       ▼
  ┌─ Follower node ────────┐              ┌─ Follower node ────────┐
  │  Raft ─► partitions    │              │  Raft ─► partitions    │
  └────────────────────────┘              └────────────────────────┘
```

- **Leader** serves all reads and writes. Clients find it on their own and follow it after a failover.
- **Raft log** is fsynced on every write. Partition files are rebuilt from the last snapshot and this log after a crash.
- **Snapshots** hold metadata, not messages, so taking one is cheap.

## Getting started

```bash
# prerequisites: Go 1.27+, Docker for the three-node cluster
make setup    # Git hooks: lint and commit message check
make build
./bin/broker serve
```

In another terminal:

```bash
./bin/broker topic create orders --partitions 3
echo 'user-1:hello' | ./bin/broker produce orders --key-separator :
./bin/broker consume orders --group billing
```

Three nodes in Docker:

```bash
make cluster
docker exec event-streaming-broker-n1-1 /usr/local/bin/broker topic create orders --addresses n1:7001,n2:7001,n3:7001
make cluster-down
```

From Go, after `go get github.com/ndgkhoa/event-streaming-broker/client`:

```go
c, err := client.New(client.Config{Addresses: []string{"127.0.0.1:7001"}})

producer := c.NewProducer(client.ProducerConfig{})
ack, err := producer.Send(ctx, "orders", client.Record{Key: []byte("user-1"), Value: []byte("hello")})
partition, offset, err := ack.Wait(ctx)

consumer, err := c.NewConsumer(client.ConsumerConfig{Group: "billing", Topics: []string{"orders"}})
messages, err := consumer.Poll(ctx)
err = consumer.Commit(ctx)
```

Complete programs are in [example_test.go](client/example_test.go).

- **Clients** `:7001` · **Raft** `:7101` · **Health, metrics and profiles** `:7201`
- Every flag has a `BROKER_*` environment variable, see `broker serve --help`.

## Project structure

```
client/       public Go client — producer · consumer group · admin calls
cmd/broker/   command line — serve · topic · produce · consume · bench
internal/     server · wire · group · cluster · raftlog · broker · record · storage · fsys
test/         e2e (in process) · chaos (real processes and SIGKILL)
deploy/       Dockerfile · three-node Compose file
docs/         project documentation
```

## Testing

```bash
make check                # linters, all tests with the race detector, govulncheck
make chaos DURATION=10m   # kill real processes under load
make fuzz                 # frame, batch and protocol decoders
```

| Risk | Test |
|------|------|
| Power loss | A simulated disk drops everything that was not fsynced, at random points. The storage engine passed 20,000 random runs. |
| Process crash | Three real processes are killed with SIGKILL under load, including all three at once. In three minutes and 159 rounds, 45,336 messages were acknowledged and each was stored exactly once and in order. |
| Network partition | The leader is cut off repeatedly, and [porcupine](https://github.com/anishathalye/porcupine) checks that the history is linearizable. |
| Unreliable network | [Toxiproxy](https://github.com/Shopify/toxiproxy) drops replies after the message was stored, breaks links in one direction and adds latency. |
| Full disk | A node that cannot write exits with an error and still has every acknowledged message after a restart. |
| Paused leader | A leader frozen while another one takes over must not answer from its old state. |
| Rolling restart | Nodes are restarted one by one under load. |
| Hostile input | Frame, batch and protocol decoders are fuzzed. |

## Performance

1 KiB messages, 6 partitions, every write fsynced. All nodes and the load generator share one laptop (Apple M4, Docker Desktop, Linux VM with 10 CPUs and 8 GB). Reproduce with `make image && DURATION=10s ./scripts/benchmark.sh`.

| | Throughput | p50 | p99 |
|---|---|---|---|
| One node, batched | 185,896 msg/s | 4.4 ms | 18 ms |
| Three nodes, batched | 52,291 msg/s | 10.8 ms | 81 ms |
| One node, one message at a time | 2,033 msg/s | 0.9 ms | 4.0 ms |
| Three nodes, one message at a time | 864 msg/s | 2.0 ms | 14 ms |

These come from one run, and a shared laptop varies a lot. Across all runs, batched throughput ranged from 36,000 to 203,000 msg/s on one node and from 17,000 to 106,000 on three. Treat the numbers as an order of magnitude.

When the leader is killed under load, writes pause for about 2 to 4 seconds at the default `--election-timeout` of 1s. Two of fifteen runs took 5 to 6 seconds.

## Limits

- It has not been used in production yet.
- All partitions share one Raft group, so adding nodes adds safety, not write throughput. All reads and writes go through the leader.
- Membership is fixed at start-up.
- There is no backup or restore command.
- A topic can have 1,024 partitions and the cluster 8,192.
- Offsets of groups that are no longer used are never removed.
- There are no transactions, compression, key compaction or per-topic permissions. With mTLS, any client holding a valid certificate can do everything.
- Each partition remembers the latest 4,096 producers. A retry from a producer already forgotten may be stored twice.

## Documentation

| Doc | Purpose |
|-----|---------|
| [system-architecture.md](docs/system-architecture.md) | Write path, storage, snapshots, design choices |
| [operations.md](docs/operations.md) | Ports, alerts, restarts, node replacement |
| [code-standards.md](docs/code-standards.md) | Commits, branches, code and tests |
| [CONTRIBUTING.md](CONTRIBUTING.md) | Set up, checks, pull requests |
| [SECURITY.md](SECURITY.md) | Report a vulnerability, what is in scope |

## License

[MIT](LICENSE) © 2026 ndgkhoa
