<!--
Title: type(scope): subject   e.g.  fix(storage): cut a torn tail on open
Types and scopes: docs/code-standards.md
Name the change by its content. No "phase" or plan references in title, branch or commits.
-->

## What & Why
<!-- What changes, and which problem does it solve? -->
- Summary:
- Refs: #

## Type of change
- [ ] feat — new feature
- [ ] fix — bug fix
- [ ] perf — performance
- [ ] refactor — no behavior change
- [ ] test — tests only
- [ ] docs — docs only
- [ ] build / ci / chore — tooling

## Risk
<!-- What breaks if this is wrong? Delete lines that do not apply. -->
- Stored data, Raft commands or wire protocol:
- Rolling restart from the previous version:
- Delivery or ordering guarantees:

## How tested
<!-- Commands run and what they showed. For a bug fix: the test that failed before. -->
-

## Checklist
- [ ] `make check` passes
- [ ] `make chaos` passes if storage, replication or the client changed
- [ ] `make fuzz` passes if a decoder changed
- [ ] Benchmark before and after, if this is about performance
- [ ] README and `docs/` match the new behavior, including limits
- [ ] No secrets committed

## Notes for reviewer
<!-- Trade-offs, follow-ups, where to look first. -->
-
