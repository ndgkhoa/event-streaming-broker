---
phase: 1
title: "Project foundation"
status: completed
priority: P1
dependencies: []
---
# Phase 1: Project foundation
## Overview
Module, layout, lint rules and CI.
## Architecture
Official Go server layout: commands in `cmd/`, everything private in `internal/`, one public package `client/`.
`internal/{fsys,storage,record,broker,raftlog,cluster,wire,server,group,admin}`.
Dependencies point inward: `server` -> `cluster` -> `broker` -> `storage` -> `fsys`.
## Implementation Steps
1. `go.mod` with Go 1.27, `.golangci.yml`, `Makefile`.
2. GitHub Actions: lint, race tests, `govulncheck`.
## Success Criteria
- [x] `make check` passes on a clean clone
## Risk Assessment
Go 1.27 is newer than the local install; `go.mod` makes the toolchain download itself.
