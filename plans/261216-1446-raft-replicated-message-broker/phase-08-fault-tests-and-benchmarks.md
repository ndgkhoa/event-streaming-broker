---
phase: 8
title: "Fault tests and benchmarks"
status: completed
priority: P1
dependencies: [7]
---
# Phase 8: Fault tests and benchmarks
## Requirements
- Processes: repeated `SIGKILL` of the leader under load. Every acknowledged message exists exactly once.
- Network: isolate the leader, heal, compare all nodes.
- History checked for linearizability with `porcupine`.
- Benchmarks: throughput, p50 and p99, one node against three, failover time.
## Success Criteria
- [x] Fault suite passes repeatedly with the race detector
- [x] README numbers state the hardware and the command
