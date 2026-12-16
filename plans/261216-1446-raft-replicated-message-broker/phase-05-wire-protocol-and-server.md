---
phase: 5
title: "Wire protocol and server"
status: completed
priority: P1
dependencies: [4]
---
# Phase 5: Wire protocol and server
## Overview
Length-prefixed binary protocol over TCP with optional mTLS.
## Architecture
Request `length | api | version | correlation id | body`. Response `length | correlation id | error code | body`. Requests on one connection run concurrently and may complete out of order.
## Requirements
- Limits: frame size, connections, requests per connection, bytes in flight for the process.
- Reading stops when a limit is reached, so TCP pushes back on the sender.
- Fetch waits for data up to a deadline.
- `not leader` errors carry the leader address.
## Success Criteria
- [x] Decoders are fuzzed and never allocate from an unchecked length
- [x] Shutdown drains accepted requests and leaks no goroutine
