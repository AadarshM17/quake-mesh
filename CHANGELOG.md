# Changelog

## [Unreleased]

### Added
- `internal/chaos`: a seeded fault-injecting transport that drops, delays and reorders replica messages, partitions nodes into groups and crashes and restarts nodes; `cluster.Options.WrapTransport` installs it in the HTTP cluster. ([#22])
- Fix the failing CI on main ([#27]).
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

### Fixed
- Anti-entropy works out the tiles a node shares with every co-replica in one ring scan per membership instead of one per peer and caller, so a restarted replica catches up sooner: in `TestAntiEntropyLoopConverges` under `-race`, 1.6 s to 0.49 s (1.7 s with `-cpu 1`, was 4.6 s). This fixes the failing CI on main. ([#36])
