# Code standards

## Commits

[Conventional Commits](https://www.conventionalcommits.org/en/v1.0.0/) with an optional scope:

```
type(scope): subject

Why the change is needed, and decisions a reader would not expect.

Refs: #12
```

| Type | Use |
|---|---|
| `feat` | New behavior for users |
| `fix` | Bug fix |
| `perf` | Faster or smaller, same behavior |
| `refactor` | Same behavior, different code |
| `test` | Tests only |
| `docs` | Documentation only |
| `build`, `ci`, `chore` | Build and dependencies, pipelines, everything else |
| `revert` | Undoes an earlier commit |

| Scope | Covers |
|---|---|
| `client`, `cli` | Go client, command line |
| `server`, `wire`, `group` | TCP server, protocol and `codec`, consumer groups |
| `cluster`, `broker`, `storage` | Raft node and `raftlog`, state machine and `record`, log engine and `fsys` |
| `admin`, `app` | Health and metrics, start-up |
| `test` | End-to-end and kill tests |
| `docker`, `release`, `ci`, `deps` | Image, publishing, pipelines, dependencies |

- Leave the scope out when a change spans the whole project, such as the README, Git hooks or the Go module: `docs: add the README`.
- The subject is imperative and has no full stop. The whole first line is at most 72 characters.
- It names the change, not a plan step: never "phase 1".
- Mark a breaking change with `!` and a `BREAKING CHANGE:` footer. Stored data, Raft commands, the wire protocol, flags and the `client` package all count.
- One commit, one change. Refactoring goes in its own commit.

`make setup` installs hooks that run the linters before a commit and check its message. CI checks the messages and the title of every pull request, except those from Dependabot. The rules are in `.commitlint.yaml`.

## Branches

`type/short-description`, such as `fix/torn-tail-on-open`.

## Code

- Everything public in `client` has a short comment, because pkg.go.dev shows it as the documentation. State defaults and limits there.
- Elsewhere, comment only what the name and signature do not say: surprising behavior, a duty of the caller, or the reason for odd code. One line. Longer reasons go in [architecture](system-architecture.md) or the commit body.
- Cognitive complexity stays at 15 or below, also checked by the linter.

## Tests

- A file starts with its types and helpers, then the tests. A test name states the behavior: `TestRetryAfterLostReplyIsStoredOnce`.
- Put a blank line between preparing, acting and checking, except in very short tests.
- Cases that differ only in data go in a slice named `tests`, with field names, and run with `t.Run(test.name, ...)`. Ordered steps on one state are a plain loop.
- Check which error came back: `require.ErrorIs`, or `require.ErrorContains` when there is no error value. A bare `require.Error` also passes when the test itself is wrong.
- Take a context with a time limit from `clustertest.Within`.
- Packages that start goroutines check for leaks with `goleak`.
- No `t.Parallel()`: many tests depend on timing.
- [testify](https://github.com/stretchr/testify): `require` by default, `assert` when the test should continue.
- Wait with `clustertest.Eventually`. It runs the condition on the test goroutine, where `require` is allowed. `require.Eventually` does not.
- `clustertest.Network` cuts nodes off completely. [Toxiproxy](https://github.com/Shopify/toxiproxy) covers the rest: lost replies, one-way failures and latency.
- Neither library may be imported outside tests. The linter checks this.
