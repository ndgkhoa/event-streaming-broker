# Operations

## Ports

| Port | Use | Exposure |
|---|---|---|
| 7001 | Clients | Application network |
| 7101 | Raft | Nodes only |
| 7201 | Health, metrics, profiles | Localhost by default. It has no authentication. |

Without the `--tls-*` flags, traffic between nodes and clients is neither encrypted nor authenticated. With them, both sides must present a certificate signed by the given CA. A node's certificate must be valid for both server and client use and name the host used in `--peers`.

Every flag also has an environment variable. See `broker serve --help`.

## Health and metrics

- `/livez`: the process is up.
- `/readyz`: the node is healthy and knows a leader.
- `/metrics`: Prometheus format. Scraping from another host needs `--admin-bind` on a private address.

| Alert on | Meaning |
|---|---|
| `sum(broker_serving_leader) != 1` for 30s | No leader, or more than one node believes it leads |
| `broker_ready == 0` for 1m | The node cannot take part |
| `broker_raft_commit_index - broker_raft_applied_index` growing | The node cannot keep up |
| `broker_raft_log_bytes` well above 512 MiB | Snapshots are failing |
| Free disk space under 20% | See "Disk space" below |

## Rolling restart

Restart one node at a time and wait for `/readyz` to return 200 before the next. On SIGTERM a node hands over leadership, finishes accepted requests and exits. Allow at least 30 seconds before SIGKILL.

## Node does not start

| Message contains | Action |
|---|---|
| `lock data directory` | Another process uses the directory. Stop it. |
| `corrupt` | The disk damaged older data. Replace the node as below. |

## Replace a node or a lost disk

1. Make sure the other two nodes are ready.
2. Stop the node and move its data directory away.
3. Start it with the same id and addresses. It receives a full copy from the leader.

Never do this on two nodes at once: acknowledged messages can be lost. A node that loses its disk also forgets its vote, so do not do it during an election or a network split.

## Majority lost

With two of three nodes down the cluster stops accepting reads and writes. Bring one back with its data. There is no command to force a single node to take over.

## Disk space

`--retention-age` (7 days by default) and `--retention-bytes` (per partition, unlimited by default) delete whole old segments. The newest segment is kept, so a partition can exceed the limit by about one segment. Each message is also in the Raft log until a later snapshot removes it.

A full disk makes the node exit. Free some space, then start it again.

## Backups

There is no backup or restore command. Replication does not protect against a deleted topic.
