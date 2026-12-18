# Contributing

Bug reports and pull requests are welcome. For a new feature, or a change to stored data, the wire protocol or the `client` package, open an issue first so we can agree on the approach.

Report security problems privately, see [SECURITY.md](SECURITY.md).

## Set up

You need Go 1.27+. Docker is only needed for the image and the three-node cluster.

```bash
git clone https://github.com/ndgkhoa/event-streaming-broker.git
cd event-streaming-broker
make setup    # Git hooks: lint and commit message check
make check    # linters, all tests with the race detector, govulncheck
```

## Make a change

1. Create a branch such as `fix/torn-tail-on-open`.
2. Add a test that fails without your change.
3. Run `make check`. Some changes need more:

   | You changed | Also run |
   |---|---|
   | Storage, replication or the client | `make chaos` |
   | A decoder | `make fuzz` |
   | Something for speed | `./scripts/benchmark.sh` before and after |

4. Update the README and `docs/` if behavior or limits changed.
5. Open a pull request and fill in the template.

Commit messages and pull request titles follow `type(scope): subject`, for example `fix(storage): cut a torn tail on open`. The scope is left out for project-wide changes: `docs: add the README`. The full rules are in [docs/code-standards.md](docs/code-standards.md), and CI checks them.

How the parts fit together is described in [docs/system-architecture.md](docs/system-architecture.md).
