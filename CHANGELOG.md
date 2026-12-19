# Changelog

All notable changes to this project are documented in this file. The format
is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the
project uses [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- Release v1.0.0 with binaries ([#46]).
- `docs/WORKED_EXAMPLE.md`, linked from the README: one real event (the M7.5 Noto earthquake) worked through its tile, ring owners, multi-network merge and the W=2/R=2 quorum overlap, with numbers a reader can check by hand; `TestWorkedExample` fails when the page and the code disagree. ([#52])

### Changed

- `internal/scenario` (behind `quakectl chaos`) is split up: config defaults and checks in `config.go`, one method per phase (choices, healthy writes, split writes, heal, converge) in `scenario.go`, and the measurements in `measure.go`. Every seed gives the same results and timeline as before. ([#51])

### Fixed

- CI: the docker job builds from `mirror.gcr.io/library/golang:1.22-alpine` (the Dockerfile's `GO_IMAGE` build arg, default `golang:1.22-alpine`) instead of Docker Hub, pulls its base images with retries and retries `docker compose build`, so a Docker Hub timeout on the runner no longer fails the job.
- `PUT /events/{id}` answered 200 to `{}`, `null` or a body missing `time`, `updated`, `lat` or `lon`, storing a phantom event at 0,0 with LWW clock 0 on every replica, and ignored anything after the first JSON value; such bodies are now a 400 and nothing is stored. ([#50])

## [1.0.0] - 2026-12-19

The first release: a leaderless store for USGS earthquake events with quorum
replication, hinted handoff, read repair, Merkle-tree anti-entropy, SWIM-style
gossip, ring rebalancing, a seeded chaos harness, live feed polling, box
queries, metrics, an OpenAPI spec, one node per process and a 5-node docker
compose cluster. Measured results, each with its command in the README's
Results section: on the full January 2024 month (2,249 USGS events), 150
seeded partition, heal and crash runs lost 0 of 176,401 acknowledged writes;
during the splits R=2 reads never returned a stale answer, while R=1 answered
79.5% to 94.7% of reads and 20.9% to 37.8% of its answers were stale; the
replay stored 0 duplicates, also with 851 derived duplicate reports mixed in;
and feed-owned polling sent 5.00x fewer requests to USGS than independent
pollers.

### Added
- Release binaries: on every `v*` tag, `.github/workflows/release.yml` runs the race tests, builds `quakectl` and `fetchusgs` for linux, darwin and windows (amd64 and arm64) with `scripts/release.sh`, smoke-tests the linux binaries and publishes the archives (each with the 1,000-event extract, so `quakectl run` works unpacked), `SHA256SUMS` and this version's CHANGELOG section as a GitHub release (a pre-release for a tag such as `v1.0.0-rc.1`); `quakectl version` and `fetchusgs -version` print the tag.
- `internal/chaos`: a seeded fault-injecting transport that drops, delays and reorders replica messages, partitions nodes into groups and crashes and restarts nodes; `cluster.Options.WrapTransport` installs it in the HTTP cluster. ([#22])
- Hinted handoff: a coordinator keeps a bounded queue of writes a replica missed and redelivers them when the replica answers again; `/cluster/status` reports pending, stored, delivered and dropped hints. ([#23])
- Read repair: after a quorum read, the coordinator pushes the newest record to replicas that replied with an older or missing copy; `/cluster/status` reports repair counts under `readRepair`. ([#24])
- Merkle-tree anti-entropy: co-replicas compare trees over the tiles they share and exchange only the differing records; `GET /merkle/{peer}`, `/merkle/{peer}/children` and `/merkle/{peer}/leaves` expose the trees, and `/cluster/status` reports sync counts under `antiEntropy`. ([#25])
- `quakectl run -derived` also replays older single-network versions derived from each event's ids list (labelled as derived, not USGS data) and prints a final-state hash; `testing/quick` properties check that the store merge is commutative, associative and idempotent. ([#28])
- SWIM-style gossip membership: nodes probe each other over `POST /gossip/ping` and `/gossip/ping-req`, mark silent members suspect then dead, refute with incarnation numbers so restarted nodes rejoin as alive, and report their view under `membership` in `/cluster/status`. ([#29])
- Ring rebalancing: the ring follows gossip membership (every member not dead), `cluster.Local.AddNode` starts a new node, and on a change the old owners of each tile whose owner set changed hand its records to the new owners and drop tiles they lost; `/cluster/status` reports moved tiles, records sent and dropped under `rebalance`. ([#30])
- `quakectl chaos`: seeded partition, heal and crash scenarios (`--seed 7 --partition 2/3`, `-runs 50`) that print a timeline, divergence at the heal, rounds and seconds until every pair's Merkle roots match, and lost acknowledged writes; anti-entropy traffic can now go through the chaos net (`cluster.Options.WrapAntiEntropy`). ([#31])
- `quakectl chaos` measures reads during the split: every acknowledged write is read from each side at R=1 and R=2 (`-reads`), and a table shows the share of GETs answered and the share of answers that were stale; `GET /events/{id}` takes an optional `r` to set the read quorum of one request. ([#32])
- Live USGS feed polling: `internal/feed` polls `all_day.geojson` with If-Modified-Since, backs off on errors, 429 (honouring Retry-After) and malformed bodies, and keeps only a node's primary tiles; `quakectl poll` runs one poller per node and writes each kept event through a quorum write. ([#33])
- `quakectl load` measures upstream load on a recorded past-day feed served locally: requests per hour, 200/304 counts and events transferred for 5 independent pollers, 5 tile-filtered pollers and feed-owned polling (one ring owner polls), which sends 5.00x fewer requests. ([#34])
- `GET /query?bbox=minLon,minLat,maxLon,maxLat&minmag=` returns the events in a box (crossing the antimeridian when minLon > maxLon) from a quorum of each covered tile's owners, merged before filtering; `GET /metrics` prints request counts by route and status, quorum failures by operation, and hint and read-repair counters in the Prometheus text format. ([#37])
- `api/openapi.yaml` describes every node route, its parameters, bodies and status codes; a contract test fails when a registered route is missing from the spec, the spec lists a route the server lacks, or a handler returns a status code the spec does not declare. ([#38])
- `quakectl serve -id -addr -peers` runs one node per process with gossip, anti-entropy and hinted handoff; a multi-stage `Dockerfile` (distroless, non-root) and `docker-compose.yml` start a 5-node cluster on `localhost:7001`-`7005`, and CI builds the image and writes and reads through that cluster. ([#39])
- `quakectl status` prints one node's view of the cluster; `quakectl top` is a live terminal view with a ring ownership panel, a node table (state, event count, replica lag) and a footer with Merkle-root agreement. `/cluster/status` adds `ringVersion` and every member's tile counts, cached per ring version (10.4 ms to 2.2 µs per request in `BenchmarkStatus`). ([#40])
- Screenshots of `quakectl top` during the January 2024 replay into the compose cluster (one node stopped and restarted) and of `quakectl chaos --seed 7 --partition 2/3`, embedded in the README and made by `scripts/demo-screenshots.sh`; `quakectl replay` writes a slice of the extract into a running cluster. ([#41])
- Results on the full January 2024 month (2,249 events) in the README: replay, duplicates before and after id merging, latency, convergence over 50 seeds per scenario and reads during the split, each with its command; `quakectl run` prints a `dups:` line, and a CI job fetches the month and runs the full-month tests, `run`, `chaos` and `bench` on it. ([#42])
- The README architecture diagram now shows the live poller, gossip, rebalancing, hinted handoff, read repair, anti-entropy and chaos, with one package table row per package; `readme_test.go` fails when a package is missing from the table or diagram, or a route in the diagram or route table is not registered. ([#43])
- CHANGELOG.md follows Keep a Changelog, with a `0.1.0` heading for the foundation built on `main`; the README starts with the CI status badge for `ci.yml` on `main`, and a CI job fails a pull request that leaves CHANGELOG.md unchanged. ([#44])
- README sections "What I learned" (quorum overlap, convergence, failed writes, the connection reuse bug, repeatable chaos) and "Next steps", citing only numbers from Results; the connection bug is re-measured (51 connections for 100 requests, write p50 1.69 ms against 1.06 ms), and `readme_test.go` fails when What I learned cites a number Results does not. ([#45])

### Fixed
- Fix the failing CI on main. ([#27])
- Anti-entropy works out the tiles a node shares with every co-replica in one ring scan per membership instead of one per peer and caller, so a restarted replica catches up sooner: in `TestAntiEntropyLoopConverges` under `-race`, 1.6 s to 0.49 s (1.7 s with `-cpu 1`, was 4.6 s). This fixes the failing CI on main. ([#36])

## [0.1.0] - 2026-12-18

The foundation, built directly on `main` before work moved to one pull
request per roadmap item.

### Added
- `cmd/fetchusgs`, which downloads USGS events from the FDSN event service, and a committed 1,000-event January 2024 extract (M2.5+).
- GeoJSON parsing of USGS features into normalised events, each assigned to a 1-degree tile.
- A last-writer-wins event store keyed on the USGS `updated` time that merges records sharing network ids.
- A consistent-hash ring with virtual nodes that maps each tile to its N owners.
- Quorum writes that fan out to N replicas and return after W acks, and quorum reads over a `Transport` interface.
- A node HTTP API with quorum and replica routes, and a peer client that speaks it.
- An in-process cluster and `quakectl run`, which replays the extract end to end over HTTP and checks every quorum read.
- `quakectl bench`, which measures quorum write and read latency on the real extract.
- GitHub Actions CI: gofmt, vet, race tests, fuzzing of the GeoJSON parser, the replay and the benchmark.

### Fixed
- The peer client drains and closes response bodies, so replica writes reuse TCP connections instead of opening a new one each.

[#22]: https://github.com/AadarshM17/quake-mesh/pull/22
[#23]: https://github.com/AadarshM17/quake-mesh/pull/23
[#24]: https://github.com/AadarshM17/quake-mesh/pull/24
[#25]: https://github.com/AadarshM17/quake-mesh/pull/25
[#27]: https://github.com/AadarshM17/quake-mesh/pull/27
[#28]: https://github.com/AadarshM17/quake-mesh/pull/28
[#29]: https://github.com/AadarshM17/quake-mesh/pull/29
[#30]: https://github.com/AadarshM17/quake-mesh/pull/30
[#31]: https://github.com/AadarshM17/quake-mesh/pull/31
[#32]: https://github.com/AadarshM17/quake-mesh/pull/32
[#33]: https://github.com/AadarshM17/quake-mesh/pull/33
[#34]: https://github.com/AadarshM17/quake-mesh/pull/34
[#36]: https://github.com/AadarshM17/quake-mesh/pull/36
[#37]: https://github.com/AadarshM17/quake-mesh/pull/37
[#38]: https://github.com/AadarshM17/quake-mesh/pull/38
[#39]: https://github.com/AadarshM17/quake-mesh/pull/39
[#40]: https://github.com/AadarshM17/quake-mesh/pull/40
[#41]: https://github.com/AadarshM17/quake-mesh/pull/41
[#42]: https://github.com/AadarshM17/quake-mesh/pull/42
[#43]: https://github.com/AadarshM17/quake-mesh/pull/43
[#44]: https://github.com/AadarshM17/quake-mesh/pull/44
[#45]: https://github.com/AadarshM17/quake-mesh/pull/45
[#46]: https://github.com/AadarshM17/quake-mesh/pull/46
[#50]: https://github.com/AadarshM17/quake-mesh/pull/50
[#51]: https://github.com/AadarshM17/quake-mesh/pull/51
[#52]: https://github.com/AadarshM17/quake-mesh/pull/52
