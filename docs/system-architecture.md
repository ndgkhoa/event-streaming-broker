# Architecture

## Path of a write

1. The client groups records into a batch, tagged with a producer id and a sequence number.
2. The leader checks the batch and proposes it to Raft.
3. Each node appends the entry to its Raft log and fsyncs it.
4. Once a majority has done so, the entry is committed and each node applies it: the batch goes to the end of its partition.
5. The leader replies with the offset.

Partition files are not fsynced on every write. After a crash they are rebuilt from the last snapshot and the Raft log, which is fsynced.

Consumers read from the leader and only ever see committed messages. The leader confirms with a majority that it still leads before it lists topics, returns offsets, or rejects a request because a topic or offset does not exist. A fetch that returns messages skips this check, because committed messages never change. A leader that was just replaced may briefly report that there is nothing new.

## Packages

| Package | Role |
|---|---|
| `client` | Public Go client: producer, consumer group member, admin calls |
| `cmd/broker` | Command line |
| `internal/app` | Start-up and shutdown order |
| `internal/admin` | Health, metrics, profiles |
| `internal/server` | TCP server: limits, backpressure, draining |
| `internal/group` | Consumer group membership, kept in memory on the leader |
| `internal/wire` | Request and response encoding |
| `internal/cluster` | Raft node, snapshots, network between nodes |
| `internal/broker` | Replicated state machine: topics, partitions, committed offsets, deduplication |
| `internal/raftlog` | Raft log on top of the storage engine |
| `internal/record` | Batch format |
| `internal/storage` | Segmented append-only log |
| `internal/fsys` | File system interface, with a disk that simulates power loss for tests |

## Storage engine

A log is a directory of segment files. Each frame carries its length, a CRC32C checksum, its offsets and a payload. On open, the last segment is scanned and cut at the first invalid frame. Damage in an older segment is reported as an error, because a crash can only tear the tail. Damage to the tail caused by a failing disk looks the same as a torn write, and is cut too.

After a failed write or fsync the log refuses further writes and the node exits. The kernel may have dropped the unwritten pages, so a second fsync could report success for lost data.

## Snapshots

A snapshot holds metadata and the end offset of each partition, not the messages. Taking one fsyncs the partition files, after which older Raft entries can be removed. Messages are copied only when a follower is too far behind to catch up from the Raft log, and then all of them are.

A deleted topic stays on disk until the next snapshot, because the previous one still refers to it.

## Consumer groups

Members join, get partitions from the broker and send heartbeats. A change of membership raises the group's generation, and members with an old generation must rejoin.

Generations contain the Raft term, and commits are checked against them inside the state machine. A consumer left over from before a failover therefore cannot move an offset back.

Membership is lost when the leader changes, so members rejoin. Committed offsets are replicated and survive. Two members may briefly read the same partition during a rebalance, but only the current owner can commit.

## Choices

| Choice | Reason |
|---|---|
| One Raft group | Much simpler to get right. A group per partition would scale writes. |
| One node is a cluster of one | Only one write path to test. |
| `raft-boltdb` only for term and vote | Tiny data that must be right, on a proven store. |
| Constructors called by hand, no DI library | The whole graph fits in `internal/app`. |
