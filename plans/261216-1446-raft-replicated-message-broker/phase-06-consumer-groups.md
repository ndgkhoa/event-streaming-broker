---
phase: 6
title: "Consumer groups"
status: completed
priority: P1
dependencies: [5]
---
# Phase 6: Consumer groups
## Overview
Membership in leader memory, committed offsets in the replicated state machine.
## Requirements
- Generation is `term << 32 | counter`.
- A membership change reassigns at once; members learn it on their next heartbeat and join again.
- Commits from an older generation are rejected by the state machine.
## Success Criteria
- [x] A dead member's partitions move after its session expires
- [x] A stale commit never moves an offset back
## Risk Assessment
Two members can briefly read one partition during a rebalance. This is within at-least-once.
