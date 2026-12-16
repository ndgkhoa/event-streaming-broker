---
phase: 2
title: "Storage engine"
status: completed
priority: P1
dependencies: [1]
---
# Phase 2: Storage engine
## Overview
Append-only segmented log, addressed by offset, that survives process and power loss.
## Architecture
- Segment: 16-byte header, then frames `length | crc32c | base offset | count | timestamp | payload`.
- Sparse in-memory index, one entry per 4 KiB, rebuilt by scanning.
- `fsys.FS` abstracts the disk; the test implementation forgets everything not synced.
## Requirements
- Roll: sync the old segment, create the new one, sync the directory.
- Open: scan, cut the torn tail of the last segment, sync it. A bad frame in an earlier segment is corruption and fails the open.
- A failed write or sync poisons the log. The kernel may drop dirty pages after a failed fsync, so a retry can report false success.
- `TruncateSuffix`, `TruncatePrefix`, `Reset`, retention by size and age.
## Success Criteria
- [x] Random append, sync and crash sequences never lose a synced frame
- [x] Every byte-level truncation of the tail recovers to a valid prefix
- [x] Frame decoder is fuzzed
## Risk Assessment
Bit rot inside the last segment is indistinguishable from a torn tail and is cut. It is logged and documented.
