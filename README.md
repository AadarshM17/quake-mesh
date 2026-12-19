# quake-mesh

[![ci](https://github.com/AadarshM17/quake-mesh/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/AadarshM17/quake-mesh/actions/workflows/ci.yml?query=branch%3Amain)

A small replicated store for USGS earthquake events, written in Go with only
the standard library. Nodes split the world into 1-degree tiles with a
consistent-hash ring, copy every write to N replicas over a JSON/HTTP API, and
answer reads with a read quorum.

This is the foundation of the project plus a seeded fault injector, hinted
handoff, read repair, Merkle-tree anti-entropy, property tests of the
store merge, SWIM-style gossip membership with failure detection, ring
rebalancing with tile handoff when members join or leave, and `quakectl
chaos`, which runs seeded partition, heal and crash scenarios and measures
convergence, lost writes, and read availability and stale reads at R=1
against R=2 during the split, and `quakectl poll`, which polls the live
USGS feed with If-Modified-Since and backoff, each node keeping only the
events in its primary tiles, and `quakectl load`, which counts the feed
requests and events transferred by independent, tile-filtered and
feed-owned polling of a recorded feed, and `quakectl serve`, which runs
one node per process, with a Dockerfile and a 5-node docker compose
cluster, and `quakectl status` and `quakectl top`, which print one node's
view and a live cluster view, with screenshots of `top` and of the chaos
timeline captured by a script. The roadmap in
[docs/ROADMAP.md](docs/ROADMAP.md) is complete as of v1.0.0; changes by
version are in [CHANGELOG.md](CHANGELOG.md), and each `v*` tag publishes
binaries of `quakectl` and `fetchusgs` for linux, darwin and windows on the
GitHub releases page.

![Real output of quakectl run and quakectl bench](docs/quakectl-run.png)

`quakectl top` during the January 2024 replay into the 5-node docker compose
cluster, with n5 stopped for events 501 to 750 and restarted for the rest
([details](#screenshots-top-during-the-replay-and-the-chaos-timeline)):

![Real output of quakectl top during the replay](docs/quakectl-top.png)

`quakectl chaos --seed 7 --partition 2/3`: the split, divergent writes on
both sides, reads during the split, the heal and the rounds until every
pair's Merkle roots match:

![Real output of quakectl chaos --seed 7 --partition 2/3](docs/quakectl-chaos.png)

## Problem

Teams that poll the public USGS earthquake API from several servers end up
repeating each other's requests, storing the same event more than once, and
disagreeing after USGS revises an event or merges reports from different
seismic networks. quake-mesh gives each node a set of tiles to own, replicates
each event to several nodes, and keeps one record per quake even when it
arrives under different network ids. The longer-term question, from the design
doc: after partitions and crashes, does a leaderless store converge to one
correct event set, and how fast?

## Approach

- **Data**: real events from the USGS FDSN Event Web Service, January 2024,
  magnitude 2.5 and up. A 1,000-event extract is committed so everything runs
  offline. Sources, licence and retrieval date are in [docs/DATA.md](docs/DATA.md).
- **Placement**: each event maps to the 1-degree tile containing its
  epicentre. A consistent-hash ring (FNV-1a plus a splitmix64 finaliser, 128
  virtual nodes per member) gives each tile an ordered owner list. The first
  owner is the primary, the node that ingests that tile.
- **Replication**: any node can coordinate. A write goes to all N owners of the
  tile and returns after W acknowledgements; a read asks the owners and returns
  the newest of the first R replies. With N=3, W=2, R=2 the read and write sets
  always overlap. A replica that misses a write gets a hint on the
  coordinator, which hands the write over once that replica answers again.
  A read pushes the newest copy it saw to any replica that answered with an
  older copy or none (read repair). In the background, co-replicas compare
  Merkle trees over the tiles they share and exchange only the records that
  differ (anti-entropy).
- **Conflict handling**: each event is a last-writer-wins register ordered by
  the USGS `updated` time, then the writing node's id, then the event id.
  Records that share any id from the USGS `ids` field are folded into one
  record that keeps the newest version and all ids as aliases. The result
  depends only on which records a store has seen, not their order (tested by
  shuffling the extract five ways, and by `testing/quick` properties below).

[docs/WORKED_EXAMPLE.md](docs/WORKED_EXAMPLE.md) walks one real event, the
M7.5 Noto earthquake (`us6000m0xl`), through these steps in numbers you can
check by hand: its tile, its three owners on the ring, how its three network
reports fold into one record in either order, and why W=2 and R=2 always
overlap. `go test -run TestWorkedExample -v .` recomputes every number on
that page.

## Architecture

Every box is a package in this repository; every edge label between nodes is
a route from `Server.routes` in `internal/api/server.go`.
`readme_test.go` fails if a package under `internal/` or `cmd/` is missing
from the diagram or the package table, or if a route in the diagram or the
route table is not one the server registers.

```mermaid
flowchart LR
    subgraph sources [USGS, public domain]
      FDSN[(FDSN query<br/>Jan 2024, M2.5+)]
      LIVE[(all_day.geojson<br/>past-day feed)]
    end

    FDSN -->|cmd/fetchusgs| X[testdata and data extracts]
    X --> ING[ingest<br/>GeoJSON parse, ids, 1-degree tile, bbox]
    ING --> RP[replay<br/>origin-time order, per-tile queues]
    LIVE -->|If-Modified-Since, backoff,<br/>Retry-After on 429| FEED[feed<br/>one Poller per node,<br/>keeps its primary tiles]
    RP -->|PUT /events/id| API
    FEED -->|PUT /events/id| API

    subgraph NODE [one node: cluster in-process, or quakectl serve per process]
      API[api<br/>Server routes, Client, /metrics]
      COORD[replicate<br/>quorum W and R, hinted handoff,<br/>read repair, write gate]
      ST[store<br/>LWW by updated time,<br/>id-alias merge, tile index]
      RING[ring<br/>128 vnodes, tile to N owners]
      GS[gossip<br/>SWIM probes, suspect, dead,<br/>incarnation refute]
      RB[rebalance<br/>ring follows gossip view,<br/>tile handoff]
      AE[antientropy<br/>Merkle tree per co-replica pair]
      API --> COORD --> ST
      RING -.owners.-> COORD
      GS -->|members not dead| RB
      RB -->|new ring under the gate| RING
      AE --> ST
    end

    COORD -->|PUT /replica/events/id<br/>writes, hints, read repair| PEERS[other nodes]
    COORD -->|GET /replica/events/id| PEERS
    API -->|GET /replica/query| PEERS
    RB -->|PUT /replica/events/id<br/>records of moved tiles| PEERS
    GS -->|POST /gossip/ping<br/>POST /gossip/ping-req| PEERS
    AE -->|GET /merkle/peer<br/>children, leaves| PEERS

    CH[chaos<br/>seeded Net: drop, delay, reorder,<br/>partition, crash, restart] -.wraps replica, gossip<br/>and anti-entropy transports.-> PEERS
    SC[scenario<br/>split, writes, crash, heal,<br/>rounds to equal roots] --> CH
    SC --> CL[cluster<br/>N nodes on loopback ports]
    CL --> NODE

    Q[cmd/quakectl<br/>run, bench, chaos, poll, load, replay,<br/>serve, status, top] --> RP
    Q --> FEED
    Q --> SC
    Q --> CL
    Q -->|GET /cluster/status, GET /query| API
    Q --> STATS[stats<br/>nearest-rank p50, p99]
```

The code paths behind the diagram:

- **Writes.** `replay` (the extract) and `feed` (the live poller) send
  `PUT /events/{id}`. The receiving node's `replicate.Coordinator` looks up
  the tile's N owners on the `ring`, sends `PUT /replica/events/{id}` to each
  and answers after W acknowledgements. Every write holds the `Gate` until
  all its puts finish.
- **Hinted handoff.** A replica that misses a write gets a hint in the
  coordinator's bounded queue; `RunHandoff` resends it with the same
  `PUT /replica/events/{id}` once the replica answers again.
- **Reads and read repair.** `GET /events/{id}` asks the owners with
  `GET /replica/events/{id}`, returns the newest of the first R replies and
  pushes that copy to replicas that answered older or empty.
  `GET /query` gathers `GET /replica/query` from a quorum of each covered
  tile's owners and filters after merging.
- **Gossip and rebalancing.** `gossip.Node.Run` probes a member per round
  with `POST /gossip/ping`, and through helpers with
  `POST /gossip/ping-req` when that fails. `rebalance` puts every member that
  is not dead on the ring, switches the ring under the write gate, and old
  owners send the records of each moved tile to its new owners.
- **Anti-entropy.** `antientropy.Node.Run` compares the Merkle tree over
  the tiles two co-replicas share, top-down through
  `GET /merkle/{peer}`, `/children` and `/leaves`, and moves only the
  differing records with the replica routes.
- **Chaos.** `chaos.Net` wraps the replica `Transport`, the gossip
  `Transport` and the anti-entropy `Peer` of an in-process `cluster`, so
  `scenario` (and `quakectl chaos`) can partition, crash and restart nodes
  with a seed and replay the same faults.

| Package | Responsibility |
|---|---|
| `cmd/fetchusgs` | Download the USGS FDSN query and write the trimmed extract (`testdata/` 1,000 events, `data/` the full month) |
| `cmd/quakectl` | `run` (replay and verify), `bench` (latency), `chaos` (partition, heal and crash scenarios), `poll` (live feed into the cluster), `load` (upstream requests by polling strategy), `replay` (extract into a running cluster), `serve` (one node per process), `status` (one node's view) and `top` (live ring ownership, node table and Merkle-root agreement) |
| `internal/ingest` | Parse and validate GeoJSON features, normalise ids, map to 1-degree tiles, bounding boxes (antimeridian-crossing included) |
| `internal/replay` | Feed events in origin-time order through each tile's primary; derived older single-network versions; duplicate counts before and after id merging |
| `internal/feed` | Poll the USGS summary feed: If-Modified-Since from the last parsed body's Last-Modified, doubling backoff on errors, 5xx, 429 and malformed bodies (Retry-After honoured), a `Keep` filter for a node's primary tiles (`PrimaryOf`), `OwnsFeed` (the ring owner of a feed polls it), and a counting server that replays a recorded past-day feed at a simulated time |
| `internal/api` | Node HTTP routes in one table (`Server.routes`), the client nodes use to call each other, `/metrics` counters and the per-ring-version ownership cache behind `/cluster/status` |
| `internal/replicate` | Quorum write fan-out and quorum reads over a `Transport` interface; bounded hinted handoff (`RunHandoff`); read repair; the write `Gate` that ring changes wait behind |
| `internal/store` | Per-node LWW store (USGS `updated` time, then node id, then event id) with id-alias merging and a tile index |
| `internal/ring` | Consistent-hash ring with 128 virtual nodes per member; each tile's ordered list of N owners |
| `internal/gossip` | SWIM-style membership: round-robin probes, ping-req through helpers, suspect and dead states with incarnation numbers, refutation and rejoin |
| `internal/rebalance` | Ring membership from the gossip view (every member not dead); on a change, the tiles whose owner set changed are handed from their live old owners to the owners they gained, and dropped by nodes that lost them |
| `internal/antientropy` | Merkle tree per pair of co-replicas over their shared tiles; top-down comparison and transfer of only the differing records |
| `internal/cluster` | Start N nodes in one process, each on its own loopback port, with optional transport wrappers for chaos |
| `internal/chaos` | Seeded fault-injecting `Net` for replica, gossip and anti-entropy messages: drop, delay, reorder, partition, crash and restart |
| `internal/scenario` | Seeded split, divergent writes, crash, heal and round-by-round convergence on an HTTP cluster; measures divergence, rounds to equal Merkle roots, lost acknowledged writes, and answered and stale reads at R=1 and R=2 during the split |
| `internal/stats` | Nearest-rank percentiles for the measurements |

Node API:

| Route | What it does |
|---|---|
| `PUT /events/{id}` | Client write. The receiving node computes the tile and coordinates a quorum write. 400 if the body leaves out (or nulls) `time`, `updated`, `lat` or `lon`, or has anything after the JSON object. 503 if fewer than W replicas acknowledge. |
| `GET /events/{id}?tile=T` | Quorum read. `tile` is required because placement is by tile. 404 if no replica has it. An optional `r` (1 to N) sets the read quorum of this request; 503 if fewer replicas answer. |
| `PUT /replica/events/{id}` | Store a record in this node only (called by coordinators). |
| `GET /replica/events/{id}` | Read this node's local copy. |
| `GET /tiles/{tile}/events` | This node's local records for one tile. |
| `GET /query?bbox=minLon,minLat,maxLon,maxLat&minmag=M` | Events in a box, newest origin time first, gathered from the owners of every tile the box covers. `minLon > maxLon` crosses the antimeridian. `minmag` is optional (without it, events with no magnitude are included); an optional `r` sets how many owners of each tile must answer (default R). 400 on a malformed box, 503 if a tile is short of `r` answering owners. |
| `GET /replica/query?bbox=...` | Every record this node holds in the box's tiles, unfiltered (called by query coordinators). |
| `GET /metrics` | Plain-text counters in the Prometheus format: requests by route pattern and status code, quorum failures by operation (`read`, `write`, `query`), and the hint and read-repair counters when they are on. |
| `GET /cluster/status` | Node id, members, quorum config, store counts, tiles this node is primary for, the ring version (`ringVersion`) and every member's primary and owned tile counts (`ownership`, cached per ring version), hint counters (`pending`, `max`, `stored`, `delivered`, `dropped`, `byTarget`) and read-repair counters (`reads`, `repaired`, `failed`), anti-entropy counters (`syncs`, `equal`, `roundTrips`, `tiles`, `pulled`, `pushed`, `failed`), the gossip `membership` list (`id`, `state`, `incarnation`) and gossip counters (`rounds`, `pings`, `acks`, `pingReqs`, `suspected`, `declared`, `refuted`, `reconnects`) and rebalance totals (`changes`, `movedTiles`, `sent`, `failed`, `dropped`). |
| `GET /merkle/{peer}` | Root hash, height and leaf count of this node's tree over the tiles it shares with `peer`. 404 if `peer` is not a member. |
| `GET /merkle/{peer}/children?level=L&i=a,b` | Child hashes of tree nodes `a`, `b` at level `L` (leaves are level 0; up to 256 indexes). |
| `GET /merkle/{peer}/leaves?i=a,b` | The tiles at leaf indexes `a`, `b` and the `(id, updated, origin)` digests this node holds in each. |
| `POST /gossip/ping` | Body `{from, members}`. Merges the sender's member list and acks with this node's list. |
| `POST /gossip/ping-req?target=T` | Same body. Pings `T` for the sender and acks with this node's list; 504 if `T` does not answer. |

[`api/openapi.yaml`](api/openapi.yaml) is the OpenAPI 3 description of these
routes: parameters, request and response bodies, and every status code each
one returns. `internal/api/contract_test.go` keeps it honest. The server's
routes live in one table (`Server.routes` in `internal/api/server.go`), and
the test fails if a route is missing from the spec or the spec names a route
the server does not register. It then sends 35 requests to a three-node
cluster, one with anti-entropy and gossip on and one with both off, and reads
back the `(route, status)` pairs each node counted for `/metrics`. Every pair
must be declared in the spec, and every status code the spec declares must
show up, except 500, which no request from outside can cause.

## Results

All numbers below were produced on 2026-12-18 by the commands shown, on an
Apple M3 Ultra, with the committed 1,000-event extract, except
[the full January 2024 month](#the-full-january-2024-month), which was run
on 2026-12-19 on the whole query. Latency numbers are
loopback HTTP inside one process, so they measure the code path, not a network.

`go run ./cmd/quakectl run` (5 nodes, N=3, W=2, R=2):

- 1,000 quorum writes, 0 failed, in 0.154 s.
- 3,000 replica copies: every event on exactly 3 nodes.
- 1,000 of 1,000 quorum reads, each sent to a different node in turn, returned
  the replayed revision.
- Primary tiles per node ranged from 11,952 to 15,145 out of 64,800 (fair share
  12,960), so the busiest node owns 17% more tiles than its fair share.

`go run ./cmd/quakectl bench` (5 nodes, N=3, W=2, R=2, 8 clients, 3 passes over
the extract):

| operation | ops | failed | ops/s | p50 | p99 | mean |
|---|---|---|---|---|---|---|
| quorum write | 3000 | 0 | 7076 | 0.91 ms | 2.73 ms | 1.01 ms |
| quorum read | 3000 | 0 | 4981 | 1.48 ms | 3.89 ms | 1.60 ms |

The write passes after the first rewrite identical records, so the stores do
not change, but each write still fans out to 3 replicas and waits for 2.
Numbers move from run to run; the screenshot above is the same run.

`go test -run '^$' -bench . -benchtime 2000x ./internal/cluster ./internal/ring ./internal/store`
(single client, sequential):

| benchmark | ns/op |
|---|---|
| BenchmarkQuorumWrite (HTTP, N=3, W=2) | 158,444 |
| BenchmarkQuorumRead (HTTP, N=3, R=2) | 173,314 |
| BenchmarkOwners (ring lookup, 3 owners) | 266.7 |
| BenchmarkPut (store) | 2,205 |

A bug found by the benchmark: the peer client did not drain response bodies,
so every replica write opened a new TCP connection and the read benchmark ran
out of local ports. After the fix, `quakectl bench` write p50 went from 1.76 ms
to 1.03 ms on the same machine. `TestClientReusesConnections` guards it.
Re-measured on 2026-12-19 by commenting out the drain in
`internal/api/client.go` and rebuilding: the test then fails with
`opened 51 connections for 100 sequential requests, want 1`, and two
`quakectl bench` runs, alternated with two runs of the fixed build, gave a
quorum write p50 of 1.69 ms and 1.66 ms (3,981 and 4,100 writes/s) against
1.06 ms and 1.05 ms (6,211 and 6,037 writes/s) with the drain. Read p50 barely
moved (1.36 ms and 1.32 ms against 1.31 ms and 1.30 ms).

### The full January 2024 month

Everything above uses the committed 1,000-event extract. This section runs
the same commands on the whole month: on 2026-12-19,
`go run ./cmd/fetchusgs -limit 0 -out data/usgs_2024-01_m2.5.geojson`
printed `kept 2249 of 2249 events`, the same 2,249 events as the fetch of
2026-12-18 (the files differ only in their `retrieved` time). The file is
not committed (see [docs/DATA.md](docs/DATA.md)). All numbers below are from
the commands shown, run one after another on 2026-12-19 on the same Apple M3
Ultra with nothing else running; `F=data/usgs_2024-01_m2.5.geojson`.

**Replay and duplicates.** `quakectl run` now also counts duplicates: it
groups everything written into quakes (records that share any USGS network
id, directly or through another record, the rule the store folds by). The
"without id merging" figure is what a store keyed by event id alone would
hold, one record per distinct id written; the "stored" figure counts, on
each node, records beyond the first for any quake.

`go run ./cmd/quakectl run -data $F`:

```
data:    data/usgs_2024-01_m2.5.geojson (2249 events, 0 skipped)
replay:  2249 quorum writes in 0.332s (6770 writes/s), 0 failed
copies:  6747 replica copies (3.00 per event)
dups:    without id merging 2249 records for 2249 quakes, 0 duplicates (0.0%); stored: 0 duplicates in 6747 records on 5 nodes (0.0%)
verify:  2249/2249 quorum reads returned the replayed revision
state:   2553 aliases, sha256 d9f8c452f1c8932f
```

`go run ./cmd/quakectl run -data $F -derived`:

```
derived: +1642 older single-network versions built from the ids lists (DERIVED, not USGS data)
replay:  3891 quorum writes in 0.521s (7465 writes/s), 0 failed
copies:  6747 replica copies (3.00 per event)
dups:    without id merging 3100 records for 2249 quakes, 851 duplicates (27.5%); stored: 0 duplicates in 6747 records on 5 nodes (0.0%)
verify:  2249/2249 quorum reads returned the replayed revision
state:   2553 aliases, sha256 d9f8c452f1c8932f
```

| replay of the month | records keyed by id alone | quakes | duplicates before id merging | duplicates stored after |
|---|---|---|---|---|
| USGS events only | 2,249 | 2,249 | 0 (0.0%) | 0 of 6,747 copies |
| plus derived single-network versions (`-derived`) | 3,100 | 2,249 | 851 (27.5%) | 0 of 6,747 copies |

- The historical query already returns one feature per quake: no two of the
  2,249 features share a network id, so on USGS data alone there is nothing
  to merge. The 2,553 aliases are the extra network ids USGS lists on those
  features (851 per copy, 3 copies).
- The duplicates come from the derived replay, which is **derived, not USGS
  data**: 1,642 single-network versions of the events that list more than
  one id, as separate network reports would arrive before USGS merges
  them. 791 of them reuse their event's own id, so keyed by id they would be
  revisions, not duplicates; the other 851 are new ids for a quake already
  stored, 27.5% of the 3,100 records. Id merging folds all of them: every
  node holds one record per quake, and the cluster ends in the same state
  hash as the plain replay.

**Latency.** `go run ./cmd/quakectl bench -data $F` (5 nodes, N=3, W=2, R=2,
8 clients, 3 passes over the month):

| operation | ops | failed | ops/s | p50 | p99 | mean |
|---|---|---|---|---|---|---|
| quorum write | 6747 | 0 | 7579 | 0.82 ms | 2.38 ms | 0.87 ms |
| quorum read | 6747 | 0 | 6914 | 1.10 ms | 2.50 ms | 1.15 ms |

**Convergence.** `go run ./cmd/quakectl chaos -data $F --seed 7 --partition 2/3`
writes 250 events healthy and the other 1,999 during the split (excerpt):

```
    0.893s  heal, restart n4 with an empty store: 1783 of 2249 written events differ across their owners; roots differ on 7 of 10 pairs
    1.105s  round 1: roots differ on 6 of 10 pairs
    1.150s  round 2: roots differ on 3 of 10 pairs
    1.185s  round 3: roots differ on 0 of 10 pairs
    1.196s  round 4: every node sees every node alive
    1.197s  roots match on all 10 pairs after 3 rounds, 0.237s
    1.355s  verify: 1117 acknowledged writes, 0 lost, 0 under-replicated; 1052 of 1132 failed writes landed anyway
```

`go run ./cmd/quakectl chaos -data $F -seed 1 -runs 50` (105 s), the same
with `-crash=false` (110 s) and with `-partition 1/4` (81 s); the per-run
ranges are read from the per-seed rows each command prints:

| scenario | acknowledged writes per run | events differing at heal | rounds to equal roots | convergence p50 / p99 | all nodes alive in every view after | lost acknowledged writes |
|---|---|---|---|---|---|---|
| 2/3 split, one crash | 959 to 1,163 | p50 1,865, max 2,039 | 2 (11 seeds), 3 (35), 4 (2), 5 (2); p50 3, p99 5 | 0.286 s / 0.356 s | p50 3, p99 6 rounds | 0 of 53,009 |
| 2/3 split, no crash (`-crash=false`) | 1,228 to 1,269 | p50 1,825, max 1,909 | 1 (all 50) | 0.189 s / 0.237 s | p50 2, p99 3 | 0 of 62,546 |
| 1/4 split, one crash (`-partition 1/4`) | 976 to 1,749 | p50 1,621, max 1,783 | 1 (4), 2 (27), 3 (15), 4 (3), 5 (1); p50 2, p99 5 | 0.260 s / 0.330 s | p50 3, p99 6 | 0 of 60,846 |

Reads during the split, summed over the 50 seeds of each command:

| scenario | R=1 answered | R=1 stale of answered | R=2 answered | R=2 stale |
|---|---|---|---|---|
| 2/3 split, one crash | 83.6% | 30.0% | 36.9% | 0 |
| 2/3 split, no crash | 94.7% | 37.8% | 50.0% | 0 |
| 1/4 split, one crash | 79.5% | 20.9% | 49.0% | 0 |

- No run lost an acknowledged write and every acknowledged write ended on
  all 3 owners, over 176,401 acknowledged writes in 150 runs; R=2 never
  answered with a stale copy, R=1 did for 20.9% to 37.8% of its answers.
- About 2.2 times the events gave about 2.3 times the divergence at heal
  (p50 1,865 against 808 for the crash scenario), and the seconds to
  converge rose by about 80% (p50 0.157 s to 0.286 s): each round moves
  more records. The rounds did not grow: with a crash, roots matched after
  a p50 of 3 rounds against 6 on the extract, and every view showed every
  node alive after a p50 of 3 rounds against 6. The split lasts 1,999
  writes instead of 750, so more protocol rounds run during it; these runs
  do not show which part of that changes the gossip timing.

`TestFullMonthRun` and `TestFullMonthChaosSeed7` check these invariants on
the fetched month (0 failed writes, every read right, 0 duplicates stored,
the derived duplicates equal to the derived versions minus those that reuse
an id, the same final state, 0 lost writes) and skip when `data/` does not
hold it; a CI job fetches the month from USGS and runs them along with the
`run`, `chaos` and `bench` commands above.

### Fault injection

`internal/chaos` wraps the peer transport. `chaos.New(inner, opts).Transport(node)`
is a `replicate.Transport`, so coordinators use it without changes, and
`cluster.Options.WrapTransport` installs it in the HTTP cluster. Per-message
faults (drop, delay up to `MaxDelay`, reorder) are chosen by hashing the seed
with the message's sender, receiver, operation, record version and send
count, so they do not depend on goroutine scheduling. `RandomSchedule(seed,
nodes, k)` produces partition, heal, crash and restart steps.

`go test -race -count=1 -v ./internal/chaos` on the same machine:

- Same seed, same faults: a 400-operation workload (drop 10%, delay 20%,
  reorder 10%, a schedule step every 40 operations) logged 968 messages with
  seed 7: 370 delivered, 100 delayed, 53 dropped, 53 reordered, 173 refused by
  a partition and 219 to or from a crashed node. A second run with seed 7 gave
  the identical log and the same success or failure for every operation;
  seed 8 gave a different log.
- Partition `{n1,n2} | {n3,n4,n5}` on the 5-node HTTP cluster, writing the
  1,000-event extract with N=3, W=2: through n1 on the minority side 279
  writes were acknowledged and 721 failed; through n3 on the majority side 721
  were acknowledged and 279 failed. Every write succeeded exactly when at
  least two of its tile's owners were on the coordinator's side. An isolated
  n1 acknowledged none of 100 writes, and all 1,000 succeeded after the heal.

### Hinted handoff

When a replica put fails (refused, dropped, timed out), the coordinator keeps
a hint: the target node and the record. It keeps one hint per target and
event id, the newest version, and at most `MaxHints` in total (default
10,000 per node); a hint past the bound is refused and counted as `dropped`.
Every node retries its hints every `HandoffInterval` (default 100 ms) and
stops a pass at a target's first failure. Counters are in `/cluster/status`.

`go test -race -count=1 -v -run Hint ./internal/chaos`, two runs on the same
machine, 5-node HTTP cluster, N=3, W=2, chaos seed 7 with 5% of replica
messages dropped, n3 crashed for writes 200 to 799 of the 1,000-event extract,
coordinators rotating over the live nodes, handoff every 20 ms:

- 960 of 1,000 writes acknowledged, 40 failed (a write fails when fewer
  than two owners take it: n3 down plus a dropped message, or two drops).
- When n3 came back it was missing 332 (first run) and 333 (second run) of
  the acknowledged writes it owns. The background third put of each write can
  finish after the client's reply, so that count moves by one or two.
- 489 hints stored and 489 delivered in both runs, 0 dropped. Pending hints
  across the cluster reached 0 about 0.9 s after the last write (896 ms and
  898 ms).
- Afterwards every owner of every acknowledged write, n3 included, held it at
  the acknowledged version or newer: 0 lost acknowledged writes, with no
  read repair or anti-entropy involved.
- With the bound set to 25 and n3 down for all 1,000 writes, each of the
  other four nodes held 25 pending hints (100 in total) and refused 490.

### Read repair

After a quorum read has its R replies and has answered, the coordinator keeps
collecting the remaining replies in the background. Every replica that
replied with an older copy or no copy gets the newest record seen; if a late
reply is newer than the answer, the replicas that answered first are
repaired with it. Repairs add no latency to the read. Each node counts the
reads that found a stale replica, and the repair writes that succeeded and
failed, in `/cluster/status` under `readRepair`. `Coordinator.Repair` turns it
on; the in-process cluster enables it unless `Options.NoReadRepair` is set.

`go test -race -count=1 -v -run ReadRepairHeals ./internal/chaos`, two runs on
the same machine, 5-node HTTP cluster, N=3, W=2, R=2, hinted handoff turned
off so nothing else heals the replica, n3 crashed for writes 200 to 799 of
the 1,000-event extract:

- All 1,000 writes acknowledged; n3 was missing 365 of the events it owns.
- One quorum read of each event, rotating over all five nodes, took 639 ms
  and 539 ms. The reads made 365 repair writes in 365 reads, 0 failed, and
  afterwards n3 held every event it owns.
- A second pass of 1,000 reads made no repair writes.

`TestReadRepairUpdatesStaleReplica` in `internal/replicate` checks the
single-key case: one owner left at an older version is at the newest version
after one read, and the repair is counted once.

`go run ./cmd/quakectl bench` after this change (late read replies are now
awaited in the background instead of cancelled): quorum write 6,629 ops/s,
p50 0.97 ms, p99 3.05 ms; quorum read 5,709 ops/s, p50 1.27 ms, p99 3.44 ms.
The table above and the screenshot are from the earlier run.

### Anti-entropy

For each pair of nodes, the tiles both own (by the ring and N) are listed in
a fixed order; in the 5-node cluster with N=3, n3 shares 16,676 to 21,765
of the 64,800 tiles with each other node. Each node builds a Merkle tree over that list: a leaf hashes the
sorted `(id, updated, origin)` digests of one tile (an empty tile hashes to
0), and each inner node hashes its 16 children. To sync, a node asks the
co-replica for its root; if the roots differ it asks for the children of
the differing nodes one level at a time, then for the digests of the
differing leaves, and finally fetches the records the peer holds newer or
it lacks (`GET /replica/events/{id}`) and sends the ones it holds newer or
the peer lacks (`PUT /replica/events/{id}`). Equal replicas cost one
request. `antientropy.Node.SyncAll` runs one
round with every co-replica, `Run` repeats it on a timer, and
`cluster.Local.StartAntiEntropy(every)` starts it on every node.

`go test -race -count=1 -v ./internal/antientropy`, two replicas of the
1,000-event extract with seeded random divergence (5% of events only on
each side, 3% with a newer version on each side; the newer versions are
derived, `updated` + 60 s, not USGS revisions):

| seed | differing events | pulled | pushed | differing tiles | requests |
|---|---|---|---|---|---|
| 1 | 169 | 77 | 92 | 131 | 6 |
| 2 | 201 | 106 | 95 | 149 | 6 |
| 3 | 149 | 72 | 77 | 113 | 6 |
| 4 | 168 | 83 | 85 | 123 | 6 |
| 5 | 167 | 83 | 84 | 131 | 6 |

In every case the ids that crossed the transport were exactly the differing
ids, the two stores were identical afterwards, and a second sync sent one
request (equal roots) and moved nothing. One changed record costs 6
requests: the root, one per inner level, and one for the leaf digests.

`go test -count=1 -v -run AntiEntropy ./internal/chaos`, two runs on the same
machine, 5-node HTTP cluster, N=3, W=2, hinted handoff and read repair off,
n3 crashed for writes 200 to 799 of the extract:

- n3 was missing 365 of the events it owns. One anti-entropy round from n3
  with its 4 co-replicas sent 19 tree and digest requests, found 214 differing
  tiles and pulled exactly those 365 records (171 ms and 167 ms; about
  1.8 s with `-race`). It pushed nothing.
- Afterwards a round from every node found equal roots on every pair.
- With `StartAntiEntropy(50ms)` on all five nodes instead, n3 held all 365
  after 278 ms and 303 ms.

### Merge properties and derived replay

The convergence argument needs the store merge (put every record of one
store into a copy of another) to be commutative, associative and
idempotent: then any mix of handoff, read repair and anti-entropy that
delivers the same records ends in the same state.
`internal/store/merge_property_test.go` checks the three properties, plus
"putting the same records in any order gives the same state", with
`testing/quick`, comparing records, alias table and tile index:

- Random records: 2,000 cases per property. Ids come from a pool of 10, each
  record lists a random subset of the pool as network ids, and updated times
  (0 to 4) and origins (3) collide often, so records fold into groups.
- Real records: 1,000 cases per property drawn from a 40-record window of
  the extract plus its derived versions (below), and once over the whole
  pool of 1,620 records split three ways. Every case ends with the 1,000
  USGS events.

All pass. As a check that the tests can fail: replacing the last tie-break
in `Newer` with `return false` made the random-record commutativity,
associativity and order properties fail (idempotence still held), and
dropping the alias union in `Put` made all four fail within the first few
cases.

The committed extract holds only the latest revision of each event. `replay.Derive`
builds **derived** data, not USGS data: for each event whose `ids` field
names more than one network, one older version per listed id, carrying only
that id and an updated time 1 s, 2 s, ... before the real one. 299 of the
1,000 events list more than one id, giving 620 derived versions.
`quakectl run -derived` replays them just before their real event and says
so in its output (excerpt):

```
derived: +620 older single-network versions built from the ids lists (DERIVED, not USGS data)
replay:  1620 quorum writes in 0.271s (5970 writes/s), 0 failed
copies:  3000 replica copies (3.00 per event)
verify:  1000/1000 quorum reads returned the replayed revision
state:   963 aliases, sha256 d99f4b68efdcb5e3
```

The plain `quakectl run` printed the same last line: the cluster ends in
the same records, alias lists and 963 aliases either way.
`TestRunDerivedEndsInPlainState` checks the full hash.

### Gossip membership

`internal/gossip` is a simplified SWIM failure detector. Each round a node
probes one member, walking a seeded random permutation of the members it
does not believe dead (each is probed once per pass). If the direct
`POST /gossip/ping` fails, it asks up to 2 other alive members to
`POST /gossip/ping-req` the target. If no ack comes back, the target is
suspect; a suspect not refuted within 3 of the suspecting node's rounds is
dead. Every ping and ack carries the sender's whole member list. A newer
incarnation always wins, and at the same incarnation dead beats suspect
beats alive. Only a member raises its own incarnation: it does so when it
hears it is suspect or dead, which is how a live node refutes a false
suspicion and how a restarted node, back at incarnation 0 with a blank
view, rejoins. Every 5 rounds a node also pings one member it holds dead,
so a node that comes back is found even if it never pings first. A
`testing/quick` test checks that merging member lists is commutative,
associative and idempotent (2,000 cases each).

Gossip traffic goes through `chaos.Net.Gossip`, so crashes, partitions and
drops apply to it. Rounds are driven by the test (each live node ticks once
per cluster round, n1 first) or by `cluster.Local.StartGossip(every)` on
timers.

`go test -count=1 -v -run Gossip ./internal/chaos`, 5-node HTTP cluster, 10
healthy rounds, then n3 crashed until every live node had it dead, then
restarted with a blank gossip state. Seeds 1 to 20, rounds counted from the
crash and from the restart:

| | 1 round | 2 rounds | 3 rounds | 4 rounds | 5 rounds | 6 rounds | 7 rounds |
|---|---|---|---|---|---|---|---|
| first node has n3 suspect | 11 seeds | 8 | | 1 | | | |
| all 4 live nodes have n3 dead | | | | 4 | 10 | 5 | 1 |
| all 5 nodes have n3 alive again | 4 | | 14 | 2 | | | |

So a crashed node was suspect within 4 rounds and dead everywhere within 7,
and the restarted node was alive everywhere, at incarnation 1 over the dead
entry's 0, within 4 rounds. The test asserts those bounds for every seed
and that no other member was ever suspected; it runs the same with `-race`,
and the same seed gives the same numbers and the same message log. A round
by round view for seed 7 (n3 as seen by each live node):

```
r1 n1:alive n2:alive n4:alive n5:alive
r2 n1:alive n2:alive n4:alive n5:alive
r3 n1:alive n2:alive n4:alive n5:alive
r4 n1:suspect n2:suspect n4:suspect n5:suspect
r5 n1:suspect n2:suspect n4:suspect n5:suspect
r6 n1:suspect n2:suspect n4:suspect n5:suspect
r7 n1:dead n2:dead n4:dead n5:dead
```

With 10% of gossip messages dropped and nobody crashed (seeds 1 to 10, 50
rounds each), live nodes were suspected 8 times, refuted 8 times and never
declared dead. Turning refutation off makes the rejoin part of the test
fail on seed 1.

### Ring rebalancing

`cluster.Local.Rebalance(ctx, viewer)` puts every member that node
`viewer`'s gossip view does not hold dead on the ring (suspects stay, so a
refuted suspicion moves nothing) and hands off data in two steps:

1. The ring switches under a write gate shared by all coordinators. A quorum
   write holds the gate from reading its owners until all N puts finished,
   including the ones still running after it answered the client, so the
   switch waits for every write routed by the old ring and new writes wait
   the few microseconds the switch takes.
2. For every tile whose set of N owners changed, every live old owner sends
   the records it holds in that tile to each owner the tile gained, and a
   node that is no longer an owner drops the tile once all of its sends were
   acknowledged. All old owners send, not one, so a record one of them
   missed still arrives; that costs up to 3 sends per record. A failed send
   keeps the old copy and is reported. Pending hints for a removed member
   are dropped, since its tiles now live elsewhere.

`cluster.Local.AddNode()` starts a new node with an empty store; the others
learn of it from its gossip pings. `/cluster/status` reports the totals.

`go test -count=1 -v -run Rebalance ./internal/chaos`, 5-node HTTP cluster,
N=3, W=2, R=2, hinted handoff and read repair off so only the rebalance
moves data, 10% of replica and gossip messages delayed by up to 10 ms, the
1,000-event extract replayed by 4 workers through each tile's first live
owner. After write 300 n6 starts, and once every node has it alive the ring
is rebalanced from n1's view while writes 300 onward run. After write 600
n3 crashes, and once every live node has it dead the ring is rebalanced
again while writes 800 onward run. Seeds 1 to 3, one run on the same
machine:

| seed | change | tiles moved (of 64,800) | moved tiles holding data | records sent | records dropped | hints dropped | gossip rounds before |
|---|---|---|---|---|---|---|---|
| 1 | n6 joins | 31,886 | 193 | 806 | 164 | 0 | 3 |
| 1 | n3 leaves | 31,036 | 241 | 990 | 0 | 75 | 5 |
| 2 | n6 joins | 31,886 | 193 | 807 | 165 | 0 | 3 |
| 2 | n3 leaves | 31,036 | 241 | 990 | 0 | 49 | 4 |
| 3 | n6 joins | 31,886 | 193 | 806 | 165 | 0 | 3 |
| 3 | n3 leaves | 31,036 | 241 | 990 | 0 | 88 | 5 |

- All 1,000 writes were acknowledged. Afterwards every event was on exactly
  its 3 owners on the final ring `n1 n2 n4 n5 n6` and on no other live node,
  and a quorum read of each event, rotating over the live nodes, returned it.
- With 6 members and N=3 a new node is one of the 3 owners of about half the
  tiles, so a join changes about half the owner sets; the 64,800-tile scan
  is the same for every seed. Sent and dropped counts move by one or two
  between runs because writes finish concurrently with the handoff; the
  leave drops nothing because n3, the only node that lost tiles, is dead.
- Each rebalance took 164 to 274 ms, during which 279 to 280 writes after
  the join and 191 to 290 after the leave finished.
- Without the handoff step (ring changed, no records sent) the test fails
  on seed 1: an event was still on its old owners n1, n2, n5 while the ring
  named n1, n2, n6. Without the write gate it still passed (8 runs, with no
  delays and with 20% of messages delayed up to 20 ms): the 64,800-tile diff
  takes longer than the injected delays, so old puts had landed before the
  handoff scanned the stores.
  `TestGateWaitsForBackgroundPuts` in `internal/replicate` covers the gate
  directly: a ring change waits for a put that is still running after its
  write returned.

`internal/rebalance` checks the same on in-memory stores without HTTP: a
join of n6 to the 5-node ring changed 31,886 tile owner sets, sent 1,614
records (each of the 538 records n6 now owns, from each of its 3 old
owners) and dropped 538 from the nodes that lost those tiles; n3 leaving
then sent 990 and dropped 0. An old owner that had lost every record does
not stop the new owner from getting them, and a refused send drops nothing.

### Chaos scenarios: partition, heal and crash

`quakectl chaos` answers the project's main question with the pieces above.
Each run starts a 5-node HTTP cluster (N=3, W=2, R=2) behind one seeded
chaos net that carries replica, gossip and anti-entropy traffic, and writes
the 1,000-event extract one event at a time:

1. 250 writes through a seeded coordinator while healthy.
2. A seeded split into groups of the `-partition` sizes (default `2/3`).
   The other 750 events are written through a coordinator on each side in
   turn, so both sides accept different writes. With `-crash` (default on)
   a seeded node crashes halfway through. At the end of the split, still
   partitioned, a read probe (`-reads 1,2` by default) reads every
   acknowledged write once from each side at each read quorum (see
   [Stale reads and read availability](#stale-reads-and-read-availability-by-read-quorum)).
3. The heal: the partition ends and the crashed node restarts with an empty
   store, no hints and a blank gossip view, as an in-memory process would.
4. Protocol rounds until every pair of nodes has equal Merkle roots over the
   tiles they share. In a round every live node runs one gossip tick (in id
   order), hands over its pending hints, then syncs its trees with one
   co-replica: the next in a seeded rotation that its gossip view does not
   hold dead. Rounds also run every 50 writes, so the views see the split.
5. A quorum read of every acknowledged write, and a check that each of its
   3 owners holds it.

Background loops are off and the scenario drives every step, so a seed
repeats its numbers: two runs of each of seeds 1 to 50 gave the same
groups, crashed node, acknowledged writes, divergence and rounds.
Convergence time is the time spent inside the rounds after the heal, run
back to back; it is protocol work on loopback, not waiting between rounds.

`go run ./cmd/quakectl chaos --seed 7 --partition 2/3` (times are from one
run on the same machine and move a little between runs; the counts do not):

```
seed 7 timeline:
    0.078s  healthy: 250 writes, 250 acknowledged
    0.078s  split {n4,n5} | {n1,n2,n3}
    0.155s  crash n4
    0.218s  divergent writes on {n4,n5}: 70 acknowledged, 305 failed
    0.218s  divergent writes on {n1,n2,n3}: 244 acknowledged, 131 failed
    0.311s  reads at R=1 from {n4,n5}: 381 of 564 GETs answered, 124 of them stale
    0.311s  reads at R=1 from {n1,n2,n3}: 564 of 564 GETs answered, 70 of them stale
    0.410s  reads at R=2 from {n4,n5}: 0 of 564 GETs answered, 0 of them stale
    0.410s  reads at R=2 from {n1,n2,n3}: 425 of 564 GETs answered, 0 of them stale
    0.422s  heal, restart n4 with an empty store: 709 of 1000 written events differ across their owners; roots differ on 7 of 10 pairs
    0.518s  round 1: roots differ on 6 of 10 pairs
    0.544s  round 2: roots differ on 5 of 10 pairs
    0.568s  round 3: roots differ on 4 of 10 pairs
    0.590s  round 4: roots differ on 4 of 10 pairs
    0.624s  round 5: roots differ on 6 of 10 pairs
    0.643s  round 6: every node sees every node alive
    0.656s  round 6: roots differ on 3 of 10 pairs
    0.683s  round 7: roots differ on 0 of 10 pairs
    0.683s  roots match on all 10 pairs after 7 rounds, 0.166s
    0.777s  verify: 564 acknowledged writes, 0 lost, 0 under-replicated; 410 of 436 failed writes landed anyway
```

Pairs can go from equal back to different (round 5): n4 and n5, both cut
off from the majority's writes, start out agreeing on the shared tiles they
both lack, and stop agreeing once one of them catches up.

`go run ./cmd/quakectl chaos -seed 1 -runs 50` on the same machine (58 s for
the 50 seeds before the read probe was added, 64 s with it), and the same with `-crash=false` and with `-partition 1/4`:

| scenario | acknowledged writes per run | events differing at heal | rounds to equal roots | convergence p50 / p99 | all nodes alive in every view after | lost acknowledged writes |
|---|---|---|---|---|---|---|
| 2/3 split, one crash | 532 to 595 | p50 808, max 880 | 5 (1 seed), 6 (28), 7 (21); p50 6, p99 7 | 0.157 s / 0.179 s | 6 rounds (36 seeds), 7 (14) | 0 of 27,760 |
| 2/3 split, no crash (`-crash=false`) | 597 to 643 | p50 676, max 713 | 1 (all 50) | 0.070 s / 0.086 s | 6 (34), 7 (13), 8 (1), 10 (2) | 0 of 31,129 |
| 1/4 split, one crash (`-partition 1/4`) | 549 to 812 | p50 703, max 771 | 2 to 7; p50 6, p99 7 | 0.146 s / 0.174 s | 3 to 8; p50 6, p99 8 | 0 of 30,778 |

- No run lost an acknowledged write, and after convergence every
  acknowledged write was on all 3 of its owners. With W=2 an acknowledged
  write is on two nodes, so one crash, even one that wipes the store,
  leaves a copy.
- A split without a crash heals in one round, by hinted handoff alone:
  every put the partition refused left a hint on its coordinator, and the
  first round delivers them. Anti-entropy then finds nothing to move.
- With an empty restart, hints cannot help with the records the crashed
  node held before it went down, so anti-entropy has to refill it. The
  other nodes only sync with a peer their gossip view holds alive, so
  convergence waits for gossip: in the crash runs it took 5 to 7 rounds,
  about as long as it took every view to show every node alive again (6 or
  7 rounds; a node probes one member it holds dead every 5 rounds).
- Most writes on the 2-node side fail (W=2 needs both minority nodes to be
  owners), but they are not undone: a failed write stays on the owners that
  took it, its hints are delivered after the heal, and it ends up on all
  its owners (410 of 436 failed writes in the seed 7 run; the other 26 had
  reached only n4, as a copy or as a hint it held, and the crash wiped
  them). Without a crash every failed write landed (asserted for seed 7).

#### Stale reads and read availability by read quorum

The read probe sends `GET /events/{id}?tile=T&r=R` through the HTTP API for
every acknowledged write, from each side of the split, cycling through the
side's live nodes as coordinators. The `r` parameter sets the read quorum
of that one request, so both settings are measured on the same cluster state
(read repair is off and the probe writes nothing, so the scenario's other
numbers do not change; a test checks that). A GET is answered when R owners
replied; an answer is stale when it is older than the acknowledged write or
says not found. Each event in the extract is written once, so in practice
every stale answer is a not found: no answer in the 100 runs of 2/3 with and
without a crash returned an older version.

Seed 7 (the timeline above), as `quakectl chaos` prints it:

```
  R                side  GETs  answered  answered %  stale  stale % of answered
  1     2 nodes {n4,n5}   564       381        67.6    124                 32.5
  1  3 nodes {n1,n2,n3}   564       564       100.0     70                 12.4
  1                 all  1128       945        83.8    194                 20.5
  2     2 nodes {n4,n5}   564         0         0.0      0                    -
  2  3 nodes {n1,n2,n3}   564       425        75.4      0                  0.0
  2                 all  1128       425        37.7      0                  0.0
```

Summed over seeds 1 to 50 (the same three runs as the table above):

| scenario | R | 2-node (or 1-node) side: answered, stale of answered | 3-node (or 4-node) side: answered, stale of answered | all GETs: answered, stale of answered |
|---|---|---|---|---|
| 2/3 split, one crash | 1 | 77.0 %, 32.4 % | 92.4 %, 12.9 % | 84.7 %, 21.8 % |
| | 2 | 21.2 %, 0 % | 49.3 %, 0 % | 35.3 %, 0 % |
| 2/3 split, no crash | 1 | 89.5 %, 40.4 % | 100 %, 17.7 % | 94.8 %, 28.4 % |
| | 2 | 28.9 %, 0 % | 71.1 %, 0 % | 50.0 %, 0 % |
| 1/4 split, one crash | 1 | 54.1 %, 54.9 % | 100 %, 0 % | 80.1 %, 16.0 % |
| | 2 | 0 %, - | 82.9 %, 0 % | 47.0 %, 0 % |

- R=2 never returned a stale answer: with W=2 and R=2 out of N=3, any two
  replies overlap the two that acknowledged the write. The price is
  availability: a GET is answered only on a side holding two of the tile's
  three owners. Without a crash exactly one side holds two owners of every
  tile, so exactly half of all GETs were answered.
- R=1 answered 80 to 95 % of GETs, but 16 to 28 % of the answers were
  stale: a coordinator that owns the tile answers from its own copy, which
  misses the writes the other side acknowledged, and a non-owner answers
  from whichever reachable owner replies first.
- The majority side is not immune at R=1: an owner there misses writes the
  minority acknowledged (12.9 % and 17.7 % stale). With a 1/4 split the lone
  node can never reach W=2, so the 4-node side holds every acknowledged
  write and none of its answers were stale.
- A side whose only live node crashed sends no GETs: in the 1/4 runs where
  the single node was the crashed one, the 1-node side has no row, which is
  why it counts 23,470 GETs against 30,778 on the other side.
- R=1 also misses GETs: a coordinator that does not own the tile needs an
  owner on its side to answer.

`internal/scenario` tests seed 7 exactly (the numbers above and a second
identical run), seed 7's read probe exactly (and that the probe changes
nothing else), the read counting on a hand-built case, seeds 1 to 5 against
the measured bounds (at most 7 rounds to equal roots and to rejoin), the
partition-only and crash-only cases, and the config errors. `TestChaosFiftySeedsLoseNothing` in `cmd/quakectl`
runs all 50 seeds and checks that R=2 gave no stale answer while R=1 gave
some and answered more; it takes about a minute, so it is skipped under `-race`
and with `-short`, and CI runs it in its own step.

### Live feed polling

`internal/feed.Poller` fetches one feed URL (by default
[all_day.geojson](https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/all_day.geojson)).
After a 200 whose body parses as a FeatureCollection it stores the
`Last-Modified` header and sends it as `If-Modified-Since` on the next
request, so an unchanged feed answers 304 with no body. A 200 whose body is
empty, truncated or not a FeatureCollection is a failure and does not move
`Last-Modified`, so the next poll fetches the whole feed again; single bad
features are skipped and reported, as in the extract. Failures in a row
(network errors, 5xx, other non-2xx, 429, malformed bodies) wait
`MinBackoff` (5 s), then double up to `MaxBackoff` (10 min); a 429 or 503
waits at least its `Retry-After`, in seconds or as an HTTP date, up to the
cap. A 200 or 304 resets the count and waits `Interval` (1 min; USGS
regenerates the feed about once a minute). `feed.PrimaryOf(ring, node)`
keeps only the events whose tile has `node` as its primary and follows ring
changes.

`go test -race ./internal/feed` checks each case against `httptest` servers:
200 then 304 with the stored date sent back, a 200 without `Last-Modified`,
four 429s in a row (10 s, then a 30 s `Retry-After` over a 20 s backoff, a
90 s HTTP-date over 40 s, and a one-hour `Retry-After` capped at 2 min)
followed by a 304, five malformed bodies, 500s doubling 1, 2, 4, 5, 5 s
against a 5 s cap, an unreachable server, and five pollers on a 5-node ring
splitting the 1,000-event extract so that each event is kept exactly once,
by its tile's primary.

`quakectl poll` starts the 5-node cluster and gives every node its own
poller. Each node writes the events it keeps through itself as a quorum
write; at the end every kept event is read back with a quorum read.
`go run ./cmd/quakectl poll -polls 2 -every 10s` against the live feed on
2026-12-19 at 08:04 UTC (the counts are from that moment; the feed changes
every minute):

```
poll  node  status  events  kept (primary)  written  skipped  Last-Modified                  next poll in  error
1     n1    200     201     26              26       0        Sat, 19 Dec 2026 08:03:30 GMT  10s           -
1     n2    200     201     28              28       0        Sat, 19 Dec 2026 08:03:30 GMT  10s           -
1     n3    200     201     36              36       0        Sat, 19 Dec 2026 08:03:30 GMT  10s           -
1     n4    200     201     46              46       0        Sat, 19 Dec 2026 08:03:30 GMT  10s           -
1     n5    200     201     65              65       0        Sat, 19 Dec 2026 08:03:30 GMT  10s           -
2     n1    304     0       0               0        0        Sat, 19 Dec 2026 08:03:30 GMT  10s           -
2     n2    304     0       0               0        0        Sat, 19 Dec 2026 08:03:30 GMT  10s           -
2     n3    304     0       0               0        0        Sat, 19 Dec 2026 08:03:30 GMT  10s           -
2     n4    304     0       0               0        0        Sat, 19 Dec 2026 08:03:30 GMT  10s           -
2     n5    304     0       0               0        0        Sat, 19 Dec 2026 08:03:30 GMT  10s           -
requests: 10 GETs to the feed; 5 x 200 5 x 304
kept:    201 distinct events, 0 kept by more than one node; n1 26 n2 28 n3 36 n4 46 n5 65
verify:  201/201 quorum reads returned the polled revision or newer, 0 writes failed
```

Each of the 201 events was written once, through its tile's primary, and a
quorum read returned it; no event was written by two pollers. The
second round cost five 304s and no bodies. Tile ownership removes the
duplicate writes, not the duplicate downloads: the feed is one file for the
whole world, so each node still fetches it. The next section measures that.
`TestPollKeepsEachEventOnce` and `TestPollBacksOffAfter429` in
`cmd/quakectl` run the command against a stand-in feed that serves the
committed extract; CI does not contact USGS.

### Upstream load: owned polling against independent pollers

The design claims that tile ownership cuts the requests a cluster sends to
USGS by about 5x for 5 nodes. `quakectl load` measures it without touching
USGS. `feed.Recording` rebuilds a past-day feed from the committed extract:
at a simulated time t it holds the events whose origin time is in the 24
hours before t, and its `Last-Modified` is the last time an event entered or
left that window. `feed.FeedServer` serves it on loopback, answers 304 to a
current `If-Modified-Since`, and counts every request by status with the
events and bytes in each 200 body. Only the clock is simulated: every poll
is a real `feed.Poller` request over HTTP, and the pollers run one at a
time in simulated-time order, so a run repeats exactly. Every poller polls
every minute and the 5 nodes start 12 s apart. Three strategies run against
the same recording, each with a fresh server:

- `independent`: 5 pollers each fetch the feed and keep every event, as 5
  servers that know nothing of each other would.
- `tile-filtered`: what `quakectl poll` does. Every node fetches the feed
  and writes only the events in its primary tiles through a quorum write.
- `feed-owned`: the feed URL is one key on the ring (`feed.OwnsFeed`), so
  only its primary polls; it writes every event through a quorum write and
  the coordinator routes each one to its tile's replicas. The other nodes
  check ownership every interval and send nothing.

`go run ./cmd/quakectl load` (1 simulated hour from 2024-01-02 00:00 UTC,
run on 2026-12-19):

```
mode           pollers  requests  per hour  200  304  events transferred  bytes    copies kept  distinct  quorum writes    verified
independent    5        300       300.0     43   257  4803                2520288  575          115       -                -
tile-filtered  5        300       300.0     43   257  4803                2520288  115          115       924 (0 failed)   115/115
feed-owned     1        60        60.0      9    51   1005                527358   115          115       1005 (0 failed)  115/115
independent / feed-owned: 5.00x requests per hour, 4.78x events transferred, 4.78x bytes
```

`go run ./cmd/quakectl load -hours 24` (same start):

```
mode           pollers  requests  per hour  200  304   events transferred  bytes     copies kept  distinct  quorum writes     verified
independent    5        7200      300.0     835  6365  70762               37238980  885          177       -                 -
tile-filtered  5        7200      300.0     835  6365  70762               37238980  177          177       14123 (0 failed)  177/177
feed-owned     1        1440      60.0      168  1272  14295               7522599   177          177       14295 (0 failed)  177/177
independent / feed-owned: 5.00x requests per hour, 4.95x events transferred, 4.95x bytes
```

The 5x holds for requests, but only for feed-owned polling. Tile filtering
alone, which is what roadmap item 10 built, sends exactly as many requests
and downloads exactly as many events as independent pollers; what it saves
is storage, one kept copy of each event instead of five (115 against 575).
Feed ownership saves both. Events transferred fall by 4.78x over one hour
and 4.95x over a day rather than exactly 5x because the owner and the
staggered independent pollers poll at different seconds and so catch a
slightly different number of feed changes. The feed owner rewrites the whole
window after every 200, so it sends more quorum writes than the
tile-filtered nodes (14,295 against 14,123 over the day), almost all of
them no-op merges of an unchanged revision.

`internal/feed` tests check the window and `Last-Modified` on a hand-built
recording, the counter (a 200, a 304, a 200 after a new event and a 405,
then a reset) and the 1,000-event recording; `TestLoadCountsUpstreamRequests`
in `cmd/quakectl` checks that one simulated hour costs 300, 300 and 60
requests, that every strategy sees the same events, and that the feed-owned
writes all read back.

### Box queries and metrics

`GET /query` turns the box into the 1-degree tiles it covers. A box with
`minLon > maxLon` wraps: `179,50,-179,52` covers columns 179, -180 and -179,
not the 358 columns in between, and longitude 180 falls in column -180 as
it does for placement. The coordinator asks each owner of those tiles once,
for all of its tiles in the box (`GET /replica/query`), and needs `r`
answering owners for every tile, so with W+R>N a query sees every
acknowledged write in the box, as a single read does. Replicas send whole
tiles; the coordinator merges the replies through a store (the same
last-writer-wins and id-alias rules) and only then filters by the exact box
and `minmag`. Filtering on the replicas would let a stale copy through: a
replica that missed a revision down to M4.2 would still match `minmag=4.5`.
`TestQueryFiltersAfterMerge` checks that case.

`TestQueryOnExtract` writes the committed 1,000-event extract into five
nodes and checks five queries against event lists worked out from the raw
GeoJSON, not from this code: Noto at M6+ (2 events), Fiji and Tonga across
the antimeridian at M4.3+ (10) and with no minimum (13), the Aleutians
across the antimeridian at M3+ (4), and the whole globe at M6+ (4). The same
Aleutian band written the other way round, `-179,50,179,52`, is the
358-degree strip between and returns 23 other events. On that cluster the
Aleutian query took 0.29 ms and the whole-globe query, which checks the
owners of 64,800 tiles, 41 to 44 ms on loopback:

```
GET /query?bbox=179,50,-179,52&minmag=3
{"bbox":"179,50,-179,52","minmag":3,"count":4,"events":[{"id":"us7000lynt",...,"lon":-179.7799,"lat":51.6969,...},
 {"id":"us6000m3f3",...},{"id":"us7000luc5",...,"lon":179.1607,...},{"id":"us7000lts6",...}],
 "tiles":9,"nodes":["n1","n2","n3","n4","n5"],"replies":5}
```

`/metrics` on the node that coordinated those queries, after the replay:

```
# HELP quakemesh_http_requests_total HTTP requests this node served, by route pattern and status code.
# TYPE quakemesh_http_requests_total counter
quakemesh_http_requests_total{node="n2",route="GET /query",code="200"} 3
quakemesh_http_requests_total{node="n2",route="PUT /events/{id}",code="200"} 185
quakemesh_http_requests_total{node="n2",route="PUT /replica/events/{id}",code="200"} 366
# HELP quakemesh_quorum_failures_total Client reads, writes and box queries this node coordinated that failed because too few replicas answered.
# TYPE quakemesh_quorum_failures_total counter
quakemesh_quorum_failures_total{node="n2",op="read"} 0
quakemesh_quorum_failures_total{node="n2",op="write"} 0
quakemesh_quorum_failures_total{node="n2",op="query"} 0
```

`TestMetrics` drives one node through a hinted write, a repaired read, an
R=3 read and an R=3 query with a replica down, a bad box and an unknown
route, and checks every resulting line, including the hint
(`quakemesh_hints_*`) and read-repair (`quakemesh_read_repair_*`) counters.

### One node per process: `quakectl serve` and docker compose

`quakectl serve -id n1 -addr :7001 -peers n1=http://n1:7001,n2=http://n2:7001,...`
runs one node: the same API server, quorum coordinator, hinted handoff, read
repair, gossip and anti-entropy as the in-process cluster, talking to the
other processes over HTTP. Every node gets the same `-peers` list (its own
entry is optional), and the ring holds every listed node. `-n`, `-w` and
`-r` set the quorums (default 3, 2, 2); `-gossip-every` (500ms),
`-ae-every` (5s) and `-hint-every` (100ms) set the background loops. SIGINT
or SIGTERM shuts the server down cleanly.

The `Dockerfile` builds a static binary in `golang:1.22-alpine` and copies
it, with the committed extract, into `distroless/static-debian12:nonroot`;
the image is 15.2 MB on disk (3.28 MB compressed content, as `docker images`
reports it). `docker-compose.yml` starts five nodes, `n1` to `n5`, published
on `localhost:7001` to `7005`:

```sh
docker compose up -d --build
QUAKEMESH_CLUSTER=http://localhost:7001,http://localhost:7002,http://localhost:7003,http://localhost:7004,http://localhost:7005 \
  go test -count=1 -run TestExternalCluster -v ./cmd/quakectl
docker compose down
```

`TestExternalCluster` waits until every node sees all five alive, writes
the first 100 events of the extract through the nodes in turn, quorum-reads
each through a different node, and waits for 300 stored copies (N=3). On a
fresh compose cluster here the copies landed as n1 87, n2 26, n3 66, n4 35
and n5 86, the same on three fresh starts. CI builds the image, starts the
cluster and runs this test on every push and pull request.

`TestServeReplicatesBetweenProcesses` starts two real serve processes (the
test binary re-runs itself as `quakectl serve`) with N=2, W=2: a write
through n1 is acked by both and n2's own store holds it. Then n2 stops, a
write through n1 misses W=2 and is hinted, and n2 restarts with an empty
store: the hint brings back the second event and anti-entropy the first.

By hand on the compose cluster after that test: with `docker compose stop
n2`, n1 listed n2 as dead 1.53 s and 1.64 s after the stop returned (two
runs). After `docker compose start n2`, n1 saw it alive again at
incarnation 1 after 0.96 s, and the restarted, empty n2 held its 26 records
again 1.32 s after the start, pushed by its co-replicas' anti-entropy
(n1 9, n3 2, n5 15).

### Cluster views: `quakectl status` and `quakectl top`

`quakectl status -addr http://localhost:7001` prints one node's
`/cluster/status` as text: its ring version and quorums, store counts, every
member's primary and owned tiles with the gossip state this node holds for
it, and the hint, read-repair, anti-entropy, gossip and rebalance counters.

`quakectl top -peers n1=http://localhost:7001,...` (the default is the
compose cluster) redraws every second (`-every`); `-n 1` prints one frame
without clearing the screen. Each frame asks every node for its status and
every pair of answering nodes for the Merkle roots of the tiles they share,
and shows:

- a ring ownership panel: each member's primary tiles as a bar, with its
  share of the 64,800 tiles and the tiles it holds as one of N replicas;
- a node table: the gossip state most answering nodes give the node (a tie
  goes to the worse state; `down` if nobody reports on it and it does not
  answer), its event count, and its replica lag, the writes acknowledged by
  the cluster that it has not received yet, counted as the hints other
  nodes hold for it;
- a footer with how many pairs' Merkle roots agree, which pairs differ, and
  which could not be compared.

`renderTop` and `renderStatus` are tested against a fixed five-node state
(one node down and suspected by half the cluster, hints for two nodes, one
pair of differing roots), compared line by line. A second test replays the
extract into an in-process cluster, checks every node's row and 10/10
agreeing pairs, then writes a newer revision of one event to its primary's
store only and checks the two pairs that include the primary and one of
the other owners are reported as differing (8/10).

Status used to count the node's primary tiles by asking the ring for the
owner of all 64,800 tiles on every request. The ring now has a version that
moves on every membership change, and the server keeps every member's tile
counts for the current version, so the ownership panel costs nothing extra.
`BenchmarkStatus` (five members, 128 virtual nodes each, handler called
directly) went from 10.4 ms and 194,423 allocations per request to 2.2 µs
and 25.

On five local `quakectl serve` processes (ports 17001 to 17005, default
flags) after `TestExternalCluster` wrote its 100 events, `top` showed
primary tiles of 15,145, 13,560, 11,952, 12,042 and 12,101 for n1 to n5,
events 87, 26, 66, 35 and 86, lag 0 everywhere and 10/10 pairs agreeing.
After killing n5 and rewriting all 100 events (one newer `updated` each)
through n1, n5 showed as `dead` with a lag of 86 and the footer as 6/10
agree with the four n5 pairs not compared. Two seconds after restarting n5
with an empty store, it was `alive` with 86 events, lag 0, and 10/10 pairs
agreed.

### Screenshots: `top` during the replay and the chaos timeline

`scripts/demo-screenshots.sh` makes the two images above from real runs. It
writes each run's terminal output to a transcript, `docs/quakectl-top.txt`
and `docs/quakectl-chaos.txt`, and renders it with headless Chrome to
`docs/quakectl-top.png` and `docs/quakectl-chaos.png`
(`--text-only` writes the transcripts without Chrome).

For `top` it starts the docker compose cluster empty and feeds it the
extract with `quakectl replay`, which writes a slice of the 1,000 events in
origin-time order into a running cluster, one quorum write at a time,
through the given nodes in turn (`-from`, `-count`, `-through`; `-wait`
first waits for every node to see every peer alive). The script writes
events 1 to 500 through all five nodes, stops n5's container, waits 5
seconds, writes events 501 to 750 through n1 to n4 and prints a frame;
then it starts n5 again, writes events 751 to 1,000 through all five and
polls `top -n 1` once a second until every pair agrees and no node is
owed a write. In the run committed (a second run printed the same counts
in the first frame):

| frame | n1 / n2 / n3 / n4 / n5 events | n5 | lag of n5 | pairs agreeing |
|---|---|---|---|---|
| n5 stopped, after event 750 | 483 / 384 / 453 / 408 / - | dead | 170 | 6/10 (the 4 n5 pairs not compared) |
| n5 restarted, 4 s after event 1,000 | 626 / 543 / 590 / 556 / 685 | alive | 0 | 10/10 |

Every write in all three slices was acknowledged (W=2 needs two of a
tile's three owners, so one stopped node does not block writes), and the
second frame's events add up to 3,000, three copies of each event. n5
came back with an empty store and refilled from the hints held for it and
from anti-entropy.

The chaos image is the same seed 7 run as the timeline in
[Chaos scenarios](#chaos-scenarios-partition-heal-and-crash); its counts
repeat exactly and only the times move. `TestChaosScreenshotTranscript`
reruns the scenario and fails if `docs/quakectl-chaos.txt` differs from
today's output in anything but the times, and `TestTopScreenshotTranscript`
checks the committed `top` frames: n5 down and owed writes with 6/10 pairs
agreeing, then every node alive with no lag, 10/10 pairs and 3,000 copies.
`TestReplayIntoServeProcesses` runs `quakectl replay` against three
`quakectl serve` processes, one of them stopped halfway.

## How to run

Release archives (`quake-mesh_<tag>_<os>_<arch>.tar.gz`, `.zip` on windows)
hold `quakectl` and `fetchusgs` for linux, darwin and windows on amd64 and
arm64, built with no cgo and checked against `SHA256SUMS`, along with the
README, the CHANGELOG and the committed 1,000-event extract, so the commands
run from the unpacked directory without Go:

```sh
./quakectl version                  # quakectl v1.0.0
./quakectl run                      # replay testdata/ into 5 nodes and verify
./fetchusgs -limit 0 -out data/usgs_2024-01_m2.5.geojson   # the full month (network needed)
```

From source, everything needs Go 1.22 or newer and nothing else.

```sh
go test -race ./...                 # unit, HTTP and end-to-end tests
go run ./cmd/quakectl run           # replay the extract into 5 nodes and verify
go run ./cmd/quakectl bench         # latency and throughput
go run ./cmd/quakectl run -derived  # also replay derived older versions
go run ./cmd/quakectl run -nodes 7 -n 3 -w 1 -r 1   # other cluster shapes
go run ./cmd/quakectl chaos --seed 7 --partition 2/3  # one scenario with its timeline
go run ./cmd/quakectl chaos -seed 1 -runs 50          # 50 seeds, p50/p99 and lost writes

go run ./cmd/quakectl poll -polls 2 -every 10s       # live USGS feed (network needed)
go run ./cmd/quakectl load -hours 24                 # upstream requests by polling strategy (recorded feed, no network)

go run ./cmd/quakectl serve -id n1 -addr :7001 -peers n1=http://localhost:7001,n2=http://localhost:7002 -n 2
docker compose up -d --build        # 5 nodes on localhost:7001-7005
go run ./cmd/quakectl status -addr http://localhost:7001  # one node's view
go run ./cmd/quakectl top           # live view of the compose cluster (Ctrl-C to quit)
go run ./cmd/quakectl replay -wait 60s -count 500   # write events 1-500 of the extract into it

go run ./cmd/fetchusgs              # re-download the extract (network needed)
go run ./cmd/fetchusgs -limit 0 -out data/usgs_2024-01_m2.5.geojson   # the full month (network needed, not committed)
go run ./cmd/quakectl run -data data/usgs_2024-01_m2.5.geojson -derived  # replay it, with duplicate counts
go test -run FullMonth ./cmd/quakectl                                  # full-month checks (skipped without the file)
scripts/screenshot.sh /path/to/chrome   # re-render docs/quakectl-run.png
scripts/demo-screenshots.sh [/path/to/chrome]  # re-capture docs/quakectl-top.png and docs/quakectl-chaos.png (Docker needed)
scripts/release.sh v1.0.0           # the release archives and SHA256SUMS in dist/
scripts/release-notes.sh v1.0.0     # that version's CHANGELOG section
```

CI (`.github/workflows/ci.yml`) runs gofmt, `go vet`, the race-enabled tests,
the 50-seed chaos test without `-race`, 20 seconds of fuzzing on the
GeoJSON parser, `quakectl run` with and without `-derived`, the seed 7
`quakectl chaos` scenario, one simulated hour of `quakectl load` and one
round of `quakectl bench` on every push
and pull request. A second job builds the Docker image, starts the 5-node
compose cluster, runs `TestExternalCluster` against it, prints one
frame of `quakectl top`, and runs `scripts/demo-screenshots.sh --text-only`.
A third job fetches the full January 2024 month from USGS and runs the
full-month tests and `quakectl run`, `run -derived`, the seed 7 `chaos`
scenario and one round of `bench` on it.

The release workflow (`.github/workflows/release.yml`) runs on every `v*`
tag: it runs vet and the race-enabled tests, builds the six archives with
`scripts/release.sh`, runs the linux/amd64 `quakectl version`, `fetchusgs
-version` and `quakectl run` from the unpacked archive, and publishes a GitHub release
whose notes are the tag's CHANGELOG section; a tag with a suffix, such as
`v1.0.0-rc.1`, publishes a pre-release, which is how the workflow is tested
before the real tag. It refuses a tag whose version has no CHANGELOG heading.

## Limitations

- `quakectl top`'s replica lag counts only hints: writes a replica missed
  because a hint was refused at the bound, or because the coordinator
  holding it restarted, do not show as lag; they show as differing Merkle
  roots until anti-entropy repairs them. Each frame builds two trees per
  pair of nodes (20 for five nodes), so frames get slower as stores grow.

- `quakectl serve` keeps the ring fixed to the `-peers` list: gossip marks
  a stopped node dead, but nothing rebalances, so writes for its tiles need
  W of the other owners and leave hints for it. Adding a node means
  restarting every node with a new list. Stores and hints are in memory, so
  a restarted container comes back empty and relies on hints and
  anti-entropy to refill.

- The chaos transport refuses partitioned or crashed messages at send time;
  a message already delayed when a partition starts is still delivered. A
  crash only cuts a node off: its store keeps its data, and a crashed node
  can still store its own copy if a client writes through it.
- Hints live in coordinator memory: a coordinator that restarts, or a hint
  refused at the bound, leaves the replica stale until something rewrites it
  or reads it. Read repair only heals keys that are read; anti-entropy heals
  the rest on its next round.
- Anti-entropy traffic goes through the chaos net only when
  `Options.WrapAntiEntropy` is set (`quakectl chaos` sets it). Trees are rebuilt from the store on every request (O(records
  + tiles)), not maintained incrementally, and the hash compares only `(id,
  updated, origin)`, so two copies that differ only in their alias lists look
  equal. The walk down the tree reads a fresh tree per request, so writes
  during a sync can make it pull or push a record that was just written.
- Read repair is not retried: a repair write that fails is counted and left
  for the next read. Repair only happens after a read reaches its quorum.
- A hint is stored on any failed put, including a timeout where the replica
  did store the record; redelivery is then a harmless duplicate. Writes that
  missed W are hinted too, so a failed client write can still land later.
- The in-process cluster shares one ring, set from one node's gossip view
  when the caller runs `Rebalance`; separate processes would each need their
  own ring and a way to agree on when to switch. The write gate is an
  in-process lock for the same reason. Read repair, hint delivery and
  anti-entropy do not hold the gate, so they can leave an extra copy on a
  node that no longer owns a tile (never a missing one). Between a crash
  and the gossip verdict, coordinators still send to the dead owner and
  writes need W of the other two. Records are sent one request each, not in
  batches, and every old owner sends, so a join costs up to 3 sends per
  moved record.
- Gossip rounds are counted per node, not in wall-clock time, and every
  message carries the whole member list, which is fine for 5 nodes but not
  for hundreds. The detection bounds above are measured for 5 nodes with
  the default settings, not derived.
- The chaos scenarios keep the ring fixed: gossip marks the other side of
  a split dead, but nothing rebalances on it, so every write still targets
  the original owners. They inject partitions and one crash only, no
  message drops or delays; each write is sent once and not retried; the
  crashed node restarts exactly at the heal; and the hints other
  coordinators hold for it survive its restart. Convergence seconds are
  for rounds run back to back in one process, so they say how much work
  convergence takes, not how long it would take with a real gossip
  interval; the round counts are the portable number. The read probe runs
  once, at the end of the split, with every write finished; it says nothing
  about reads racing writes, and since each event is written once its stale
  answers are not-founds, not older revisions.
- Box queries return every match in one response, with no paging, and a
  box covering many tiles costs one ring lookup per tile (64,800 for the
  globe). Only the HTTP client can query replicas by box: a coordinator whose
  transport is wrapped by the chaos net answers `/query` with 500, so the
  chaos scenarios do not exercise it. Counters in `/metrics` live in memory
  and restart at zero with the node.
- Reads need the tile. If USGS moves an event across a tile boundary in a
  revision, the old copy stays on the old tile's replicas.
- Id-alias merging only happens on nodes that hold both records, so two
  network reports that land in different tiles are not merged.
- The committed extract holds only the latest revision of each event (the
  historical query does not return older ones), so the plain run exercises no
  revisions. The `-derived` replay and the store tests use derived older
  single-network versions instead, labelled as derived; they are not
  observed USGS revisions and only differ in id, ids and updated time.
- The live poller keeps its `Last-Modified` in memory, so a restarted node
  fetches the full feed once. Backoff has no jitter, so nodes that fail
  together retry together. `quakectl poll` runs a fixed number of polls and
  does not yet run inside a long-lived node.
- Feed-owned polling exists only in `quakectl load`; `quakectl poll` still
  has every node fetch the feed. The load measurement uses a feed rebuilt
  from the historical extract (labelled as recorded, not a capture of the
  live feed, which changes every minute rather than only when an event
  enters or leaves), and it does not crash the feed owner, so the takeover
  by the next ring owner is not measured.
- All nodes run in one process on loopback. There is no multi-process or
  container deployment yet, and latency numbers do not include a real network.
- Tile ownership is uneven at 128 virtual nodes (up to 17% over fair share in
  the run above).

## What I learned

Every number here is from the [Results](#results) section, where each comes
with the command that produced it.

- **Quorum overlap is a guarantee you can measure, and it costs
  availability.** With N=3, W=2 and R=2, any two replies include one of the
  two replicas that acknowledged a write. Over the 50 seeded 2/3 splits with
  a crash, reads at R=2 returned a stale answer 0 times, while R=1 answered
  84.7% of reads but 21.8% of those answers were stale. R=2 answered only
  35.3%: a read succeeds only on the side of the split that still holds two
  of the tile's three owners. Choosing R is choosing which of those two
  failures you would rather show a client.
- **Convergence was limited by failure detection, not by data transfer.**
  A split without a crash healed in 1 round, because every write the
  partition blocked had left a hint that was delivered at once. A node that
  restarted empty took 5 to 7 rounds, about as long as it took every gossip
  view to see every node alive again: nodes only run anti-entropy with a
  peer they believe is alive. On the full month, with about 2.2 times the
  events, the rounds did not grow; each round just moved more records.
  Across 176,401 acknowledged writes in 150 runs, none was lost, because
  W=2 means one crash, even one that wipes a store, always leaves a copy.
- **A failed write is not an undone write.** Writes on the minority side
  mostly failed their quorum but stayed on the owners that took them, and
  hints and anti-entropy spread them after the heal (410 of 436 in the
  seed 7 run). A client that retries after an error may find its first
  attempt already stored.
- **The benchmark found a bug the tests did not.** The peer client closed
  response bodies without reading them to the end, so Go's HTTP client
  could not reuse the connection: 100 sequential requests opened 51
  connections instead of 1. Every replica write paid for a new TCP
  handshake, and the read benchmark ran out of local ports. Draining the
  body moved the quorum write p50 from 1.69 ms to 1.06 ms in the
  re-measurement, and `TestClientReusesConnections` now fails if it comes
  back.
- **Chaos is only useful when a seed repeats.** The scenarios turn the
  background loops off and drive every gossip, hint and anti-entropy round
  themselves, and the fault injector picks per-message faults by hashing
  the seed with the message rather than drawing from a shared random
  stream. Two runs of each of seeds 1 to 50 gave the same groups, crashed
  node, acknowledged writes, divergence and rounds, so a failing seed can
  be replayed and the seed 7 test asserts exact counts.

## Next steps

In rough order, each starting from a limitation listed above:

- Let `quakectl serve` rebalance: rebuild the ring from the gossip view
  instead of the fixed `-peers` list, and agree across processes on when to
  switch, which the in-process write gate does not cover.
- Keep stores and hints on disk, so a restarted container does not come
  back empty and lean on anti-entropy for everything it held.
- Run feed-owned polling inside long-lived nodes, crash the owner, and
  measure how long the next ring owner takes to pick the feed up.
- Add message drops and delays to the chaos scenarios, and read while
  writes are still in flight, so stale reads can include older revisions
  and not only not-founds.
- Measure latency and convergence on the docker compose cluster, where
  requests cross a real network stack between processes.
- Maintain Merkle trees incrementally and hash alias lists too, so two
  copies that differ only in aliases are repaired.
