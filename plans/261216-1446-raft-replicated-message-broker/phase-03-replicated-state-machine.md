---
phase: 3
title: "Replicated state machine"
status: completed
priority: P1
dependencies: [2]
---
# Phase 3: Replicated state machine
## Overview
Topics, partitions, producer deduplication and committed offsets, driven only by ordered commands.
## Architecture
- Commands: create topic, delete topic, append batch, commit offsets.
- Topic id is the log index that created it and names the directory, so a recreated topic never reuses files.
- Manifest: topics, partition end offsets, producers, group offsets.
- Local restore: cut each partition to the manifest end, then Raft replays the rest.
- Full restore: manifest followed by partition frames, used by a lagging follower.
## Requirements
- Apply is deterministic: no clock, randomness or map order in results.
- A disk error during apply stops the node. Skipping a command would fork its state.
- Producer table is bounded per partition, evicting the oldest offset.
## Success Criteria
- [x] Two machines fed the same commands export identical state
- [x] Crash at any point, restore and replay gives the same state
## Risk Assessment
After eviction a very late retry can be stored twice. Documented.
