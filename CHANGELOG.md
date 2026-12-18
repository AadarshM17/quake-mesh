# Changelog

## [Unreleased]

### Added
- `internal/chaos`: a seeded fault-injecting transport that drops, delays and reorders replica messages, partitions nodes into groups and crashes and restarts nodes; `cluster.Options.WrapTransport` installs it in the HTTP cluster. ([#22])
