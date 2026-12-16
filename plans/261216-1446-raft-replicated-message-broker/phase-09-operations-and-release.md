---
phase: 9
title: "Operations and release"
status: completed
priority: P2
dependencies: [8]
---
# Phase 9: Operations and release
## Requirements
- Admin HTTP: `/livez`, `/readyz`, `/metrics`, `pprof`, bound to localhost by default.
- Distroless image, three-node compose file, GoReleaser.
- README with guarantees and limits, architecture doc, runbook.
## Success Criteria
- [x] Compose cluster survives stopping one container
- [x] Rolling restart loses nothing
