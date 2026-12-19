# Design: quake-mesh

## Problem
Many teams poll the same public earthquake API from several servers. The servers repeat each other's requests and store the same event more than once. They also disagree after USGS revises a magnitude or merges events reported by different seismic networks. quake-mesh is a small replicated event store written in Go that fixes this. Each node polls only the map tiles it owns. Writes are copied to several nodes, nodes repair each other in the background, and the store keeps answering reads when the network splits. A chaos harness then measures the result. The question it answers: after partitions and node crashes, does a leaderless, eventually consistent store converge to one correct event set that holds the latest revision of every event, and how fast does it get there?

Target roles: Backend, platform and infrastructure software engineer interns. It shows Go, API design and distributed-systems basics: partitioning, replication, failure handling and testing under faults.

## Data (real, public)
- USGS Earthquake Catalog FDSN Event Web Service, GeoJSON historical query (deterministic replay of January 2024, M2.5+): https://earthquake.usgs.gov/fdsnws/event/1/query?format=geojson&starttime=2024-01-01&endtime=2024-02-01&minmagnitude=2.5 (US Government work, public domain (USGS); no key or sign-in)
- USGS real-time GeoJSON summary feed, past day (live mode; events carry an updated timestamp and an ids list of merged events): https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/all_day.geojson (US Government work, public domain (USGS); no key or sign-in)
- USGS FDSN Event service documentation (parameters and fields): https://earthquake.usgs.gov/fdsnws/event/1/ (US Government work, public domain (USGS))

Project type: cli-or-library-package

## Architecture
cli-tool; UI: terminal; stack: Go 1.22 (standard library only: net/http, encoding/json, context, sync, hash/fnv, log/slog, testing with -race and fuzzing), Consistent-hash ring with virtual nodes for tile ownership, Gossip membership with failure detection (SWIM-style, simplified), Merkle-tree anti-entropy and read repair, Last-writer-wins registers keyed by USGS updated time, with node-id tie-breaks, JSON over HTTP node API with an OpenAPI 3 spec file, Docker and docker compose for a 5-node local cluster, GitHub Actions (go vet, go test -race, build, release binaries), Git tags for versioned releases (v0.1.0 and up)

## Modules
The package table and diagram in the README's Architecture section are the
current map of the code; `readme_test.go` checks them against the packages
and routes. In short:
- ingest: normalises USGS GeoJSON features, ids and bounding boxes, and maps each event to a 1-degree tile.
- feed: polls the live past-day feed with If-Modified-Since, backoff (Retry-After on 429) and a filter for a node's primary tiles.
- ring: consistent-hash ring with 128 virtual nodes that assigns each tile an ordered list of N owners.
- gossip: SWIM-style membership and failure detection that spreads alive, suspect and dead states with incarnation numbers.
- rebalance: puts every member gossip does not consider dead on the ring and hands off the records of tiles whose owners changed.
- store: per-node event store. LWW merge on the USGS updated time. Merges events that are the same quake under different network ids using the ids field.
- replicate: write fan-out with a configurable write quorum W and read quorum R, hinted handoff for down replicas, read repair and the write gate ring changes wait behind.
- antientropy: Merkle tree per pair of co-replicas over their shared tiles, top-down comparison and transfer of only the differing events.
- api: node HTTP API (PUT/GET /events/{id}, GET /tiles/{t}/events, GET /query?bbox=&minmag=, /cluster/status, /metrics, replica, Merkle and gossip routes) with an OpenAPI file and a contract test.
- cluster: starts N nodes in one process on loopback ports, with hooks to wrap their transports.
- chaos: in-process fault injector that drops, delays and reorders messages, partitions the network, and crashes and restarts nodes on a seeded schedule.
- scenario: seeded partition, heal and crash runs that measure divergence, rounds to convergence, lost writes and reads during the split.
- replay: feeds the historical month into the cluster in origin-time order, optionally with derived older revisions, so every run can be repeated.
- stats: nearest-rank percentiles.
- quakectl: CLI with subcommands run, bench, chaos, poll, load, replay, serve, status and top. top is a live terminal view of ring ownership, node state and replica lag.

## Results to measure
- Convergence time: seconds (and gossip rounds) until all replicas hold identical Merkle roots after a partition heals. Reported as p50 and p99 over 50 seeded chaos runs.
- Divergence at heal time: the count of events whose replicas differ at the moment a partition ends, compared with zero after repair.
- Lost writes: acknowledged writes missing from the final state. Target is 0 at W=2, R=2, N=3 with single-node crashes.
- Stale-read rate during a partition at R=1 compared with R=2, to show the consistency and availability trade-off.
- Read availability during a 2-3 node split: the share of GET requests answered, by quorum setting.
- Upstream load: USGS requests per hour for 5 nodes with tile ownership, against 5 independent pollers (target of about 5x fewer).
- Duplicate rate: events stored twice under different network ids before and after merging, on the January 2024 replay.
- Write and read latency p50 and p99 from a go test benchmark on a local 5-node cluster.

## Tests
- Unit tests for ring ownership: balance within a stated tolerance, and minimal tile movement when a node joins or leaves
- LWW merge property tests: merge is commutative, associative and idempotent, using testing/quick or fuzzing
- Fuzz test for the GeoJSON parser against malformed and partial features
- Merkle anti-entropy test: two replicas with random divergence converge, and only the differing keys are transferred
- Quorum tests with W+R>N: a read after an acknowledged write returns that write or a newer one
- Chaos tests with fixed seeds: partition, heal and crash-restart scenarios assert convergence and zero lost acknowledged writes
- Replay test: a 1,000-event fixture of real USGS records (saved from the query URL) ends in a known final state
- HTTP API contract test that checks handlers against the OpenAPI file
- go test -race ./... and go vet in GitHub Actions on every push

## Demo
One screenshot of `quakectl top` running the January 2024 replay on a 5-node docker compose cluster. A ring panel shows which tiles each node owns. A node table shows alive, suspect or dead state, event count and replica lag. A footer line shows the live Merkle-root agreement. A second screenshot comes from `quakectl chaos --seed 7 --partition 2/3`. It prints a timeline with the split, divergent writes on both sides, the heal, and the roots matching again after a stated number of seconds. A summary table below it shows lost writes of 0 and the p50 and p99 convergence times.
