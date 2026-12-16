# Security

## Supported versions

Only the latest release gets security fixes.

## Report a vulnerability

Please do not open a public issue. [Report it privately on GitHub](https://github.com/ndgkhoa/event-streaming-broker/security/advisories/new) with the version, the steps to reproduce it and what an attacker could do.

## What counts as a vulnerability

In scope:

- A client without a valid certificate gets access when mutual TLS is on.
- Input from the network crashes a node, or makes it use memory without limit.
- Secrets end up in logs or error messages.

Known limits, not vulnerabilities:

- Without TLS flags, traffic is not encrypted and anyone who reaches the port has full access.
- With mutual TLS, every client with a valid certificate can read, write and delete everything. There are no per-topic permissions.
- The health, metrics and profiling port has no authentication. Do not expose it.
- Data on disk is not encrypted, and the data directory is trusted.
