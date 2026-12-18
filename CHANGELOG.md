# Changelog

## [Unreleased]

### Added
- `internal/chaos`: a seeded fault-injecting transport that drops, delays and reorders replica messages, partitions nodes into groups and crashes and restarts nodes; `cluster.Options.WrapTransport` installs it in the HTTP cluster. ([#22])
- Hinted handoff: a coordinator keeps a bounded queue of writes a replica missed and redelivers them when the replica answers again; `/cluster/status` reports pending, stored, delivered and dropped hints. ([#23])
