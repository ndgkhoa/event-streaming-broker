# Code review checklist

Use this for every change before calling it done, and for every review. Read the whole function around a change, not only the diff. Go from top to bottom: a design problem makes later points irrelevant.

A finding needs a concrete failure: this input or state gives this wrong result. Where a test can show it, write the failing test first, then fix. Mark anything without a failure as `nit`; nits never block.

## 1. Design
- [ ] The change is needed now, belongs in this package, and is the simplest version that works.
- [ ] Dependencies follow `docs/system-architecture.md`. `storage` and `broker` know nothing about Raft or the network.
- [ ] A new dependency is worth it compared with a small amount of own code, and is maintained.
- [ ] A decision recorded in the docs or plan is not reversed without asking the owner.

## 2. Correctness of data
- [ ] Nothing is acknowledged before a majority has fsynced it.
- [ ] `Broker.Apply` gives the same result on every node: no clock, randomness, map order, local disk state or configuration.
- [ ] A user mistake returns `Result.Err`. Only a local failure stops the node, because an error in `Apply` stops every node.
- [ ] After a failed write or fsync the log is not used again. New files and directories have their parent directory fsynced.
- [ ] "Does not exist" and "out of range" are only answered by a confirmed leader. Clients act on them by giving up or resetting.
- [ ] State from an older term or generation cannot overwrite newer state.
- [ ] A retry is safe at every step, including when the first attempt succeeded but its reply was lost.

## 3. Concurrency
- [ ] Every goroutine has a clear owner and a way to stop, and something waits for it.
- [ ] No lock is held while blocking on a channel, network or disk, unless the reason is known and the other side cannot need that lock.
- [ ] State that several goroutines use is guarded on reads too. Shared connections may be closed by another user at any time.
- [ ] Blocking calls take a context or have a timeout.

## 4. Limits and hostile input
- [ ] Each length, count and name from the network is checked before memory is allocated for it.
- [ ] Every queue, map, cache and connection count has a limit. If not, the README lists it under limits.
- [ ] A slow or silent client cannot hold shared memory or slots for long.
- [ ] Secrets never reach logs, errors or the repository.

## 5. Errors
- [ ] No error is dropped. `_ =` is used only where failing changes nothing.
- [ ] Errors are wrapped with what was being done, and compared with `errors.Is` or `errors.AsType`.
- [ ] Errors are either returned or logged, not both.
- [ ] Callers see permanent errors. Only temporary ones are retried, with backoff.

## 6. Tests
- [ ] The test fails without the change. Run it that way once.
- [ ] Tests check behaviour, with messages that show what was received and what was expected.
- [ ] Changes to storage, replication or the client pass `make chaos`. Changes to a decoder pass `make fuzz`.
- [ ] Assertions use testify. Network faults use Toxiproxy or `clustertest.Network`.
- [ ] No fixed sleep stands in for a condition, and no test was weakened to pass.

## 7. Clean code
Clarity comes before brevity. Code that a reader must run in their head to understand needs another pass.

**Names**
- [ ] A name says what a thing is or does, without abbreviations the reader must decode. Short names are fine in a few lines of scope.
- [ ] A function does what its name says and nothing more. Booleans read as a statement: `loaded`, `draining`.
- [ ] One concept has one word everywhere: `offset`, `term`, `generation`.

**Functions**
- [ ] A function does one thing at one level of detail. If its parts need headings, split it.
- [ ] Errors and special cases return early, so the main path is not indented.
- [ ] Cognitive complexity stays at 15 or below. The linter checks this outside tests.
- [ ] No boolean parameter switches behaviour. Two or more results of the same type are named or put in a struct.

**Structure**
- [ ] No logic is repeated a third time. Two similar pieces may stay separate if they will change for different reasons.
- [ ] No interface, option or helper exists for a future need. An interface has two real implementations, or is required by a library.
- [ ] Numbers with a meaning have a name. Default values in a config table do not need one.
- [ ] No unused code, commented-out code or leftover parameter.
- [ ] A file covers one topic. Past about 200 lines, look for a split. Do not split only to meet the number.
- [ ] Refactoring and behaviour changes are separate commits.

**Comments**
- [ ] Everything public in `client` has a short comment with its defaults and limits, because it is the published documentation.
- [ ] Elsewhere, a comment exists only where the name and signature mislead or hide something: a surprising behaviour, a duty of the caller, or the reason for odd code. It is one line and true for the current code.

## 8. Operations
- [ ] An operator can see the new failure in a metric, `/readyz` or a log line.
- [ ] Metric labels have few possible values.
- [ ] A rolling restart from the previous version works. Changes to stored data, commands or the protocol get a new version number.
- [ ] README and `docs/` still match the code, including limits and guarantees.

## Before finishing
- [ ] `make check` passes on the final code.
- [ ] Commits and the pull request title follow `docs/code-standards.md`, without phase numbers or AI references.

## Sources
- [Google: what to look for in a code review](https://google.github.io/eng-practices/review/reviewer/looking-for.html)
- [Go Code Review Comments](https://go.dev/wiki/CodeReviewComments) and [Go concurrency review](https://go.dev/wiki/CodeReviewConcurrency)
- [Google Go style guide](https://google.github.io/styleguide/go/guide) and [Uber Go style guide](https://github.com/uber-go/guide/blob/master/style.md)
- [Google SRE launch checklist](https://sre.google/sre-book/launch-checklist/)
- Section 2 and parts of 3 and 4 come from bugs found in this repository.
