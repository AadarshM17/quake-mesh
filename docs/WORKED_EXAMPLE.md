# Worked example: one earthquake through quake-mesh

This page follows one real event from the committed extract through the four
steps that decide what quake-mesh stores and where: the tile, the ring
owners, the merge of reports from several networks, and the quorum overlap.
Every step is small enough to check with pencil and paper. The numbers come
from the code: `go test -run TestWorkedExample -v .` recomputes each one,
prints it, and fails if this page and the code disagree.

## The event

The 2024 Noto Peninsula, Japan earthquake, the largest event in
`testdata/usgs_2024-01_m2.5_first1000.geojson`, as the GeoJSON parser
(`internal/ingest`) reads it:

| field | value |
|---|---|
| `id` | `us6000m0xl` |
| `ids` (sorted) | `at00s6kml3`, `pt24001001`, `us6000m0xl` |
| magnitude | 7.5 (`mww`) |
| latitude, longitude | 37.4874, 137.271 |
| `updated` (Unix ms) | 1797381415675 |

USGS lists three ids because three seismic networks (codes `us`, `pt` and
`at`) reported this quake and USGS merged their reports into one event.

## Step 1: the tile

A tile is the 1-degree cell named `floor(lat)_floor(lon)`
(`ingest.TileOf`):

- floor(37.4874) = 37, floor(137.271) = 137, so the tile is **`37_137`**.

Watch the sign on western and southern coordinates: floor rounds down, not
towards zero. A second event from the extract, `hv73706337` south of Fern
Forest, Hawaii, is at 19.3323333333333, -155.122: floor(-155.122) is -156,
so its tile is **`19_-156`**, the cell from 156 W to 155 W, not `19_-155`.

## Step 2: the owners on the ring

The ring (`internal/ring`) holds 128 points per node. Point `n1#91` is node
n1's 91st virtual node, placed at `ring.Hash("n1#91")`. A tile's owners are
found by hashing the tile name and walking clockwise (to larger hashes) until
N = 3 distinct nodes have been seen. The hashes are FNV-1a with a splitmix64
finaliser, which is tedious by hand, so here they are (from the 5-node ring
n1 to n5 that `quakectl run` and `quakectl chaos` use):

| position | hash (hex) | point |
|---|---|---|
| just before the tile | `01fae0b3f80d3272` | n5#104 |
| **tile `37_137`** | **`02e634c0ccaf17ec`** | |
| 1st point after | `03897cb884dc77c5` | n1#91 |
| 2nd | `039e61b02dc4371a` | n5#90 |
| 3rd | `03d3fa8829ce210a` | n3#19 |
| 4th | `03e30d0570749f65` | n3#18 |
| 5th | `03e8e3c3480187e3` | n2#84 |

Check by hand: the first point whose hash is at least the tile's is n1#91, so
**n1 is the primary** (it polls USGS for this tile). The next two points
belong to n5 and n3, which are new, so the owners are **n1, n5, n3** and the
walk stops. A point of a node already in the list does not count: with N = 4
the walk would pass n3#18 (n3 is already an owner) and take n2 from n2#84.

The same walk for `19_-156` (hash `392f5b1ebfef7f8b`) meets n5#65, n1#32 and
n3#8, so its owners are n5, n1, n3.

## Step 3: merging the reports of three networks

The historical query only returns the final revision, so `quakectl run
-derived` adds **derived (not USGS) older versions**: one per listed id, each
naming only that id, with `updated` 1,000 ms older per position in the sorted
list (`replay.Derive`). For this quake:

| record | id | ids | `updated` |
|---|---|---|---|
| A (derived) | `us6000m0xl` | `us6000m0xl` | 1797381412675 (−3000) |
| B (derived) | `pt24001001` | `pt24001001` | 1797381413675 (−2000) |
| C (derived) | `at00s6kml3` | `at00s6kml3` | 1797381414675 (−1000) |
| D (USGS) | `us6000m0xl` | all three | 1797381415675 |

The replay sends them oldest first. The store (`internal/store`) folds every
stored record that shares an id with the incoming one into a group and keeps
the newest, ordered by `updated`, then the writing node's id, then the
event id:

| after | stored records | why |
|---|---|---|
| A | 1: `us6000m0xl` | first record |
| B | 2: `pt24001001`, `us6000m0xl` | B shares no id with A |
| C | 3: `at00s6kml3`, `pt24001001`, `us6000m0xl` | C shares no id with A or B |
| D | **1**: `us6000m0xl` with aliases `at00s6kml3`, `pt24001001` | D shares an id with each of A, B and C; D has the newest `updated` |

Between C and D the store holds three records for one quake. A is only an
older revision of `us6000m0xl`, but B and C are new ids for a quake already
stored: they are 2 of the 851 derived duplicates the README counts on the
full month, and D is what folds them away. A `GET /events/pt24001001` after D returns the `us6000m0xl`
record through the alias.

Now send them newest first: D, C, B, A. D is stored with all three ids. Each
of C, B and A shares an id with D and is older, so D stays the winner and the
store reports no change. The final state is the same **1** record. That is
the order-independence property the tests check by shuffling the extract and
with `testing/quick`.

When two versions have the same `updated`, the writing node's id breaks the
tie: if n1 and n5 both store D, the copy from **n5** wins because `"n5"` sorts
after `"n1"`. Every replica applies the same rule, so they agree without
talking to each other.

## Step 4: why W = 2 and R = 2 always see the latest write

With N = 3 owners {n1, n5, n3}, a write returns once W = 2 owners have
acknowledged it, and a read returns the newest of the first R = 2 replies.
List every possible acknowledging pair and every possible reading pair:

| | read {n1, n5} | read {n1, n3} | read {n5, n3} |
|---|---|---|---|
| write acked by {n1, n5} | n1, n5 | n1 | n5 |
| write acked by {n1, n3} | n1 | n1, n3 | n3 |
| write acked by {n5, n3} | n5 | n3 | n5, n3 |

All **9 of 9** cells name at least one node that holds the write, because two
pairs drawn from three nodes must share a node (2 + 2 > 3). That node's copy
wins the comparison in step 3, so the read returns the acknowledged write or
a newer one.

At R = 1 that fails: if the write was acknowledged by {n1, n5} and n3 missed
it (it was down, or on the other side of a partition), a read that hears only
from n3 returns the older version or nothing. Of the 3 × 3 = 9 combinations
of an acknowledging pair and a single reader, **3 of 9** miss the write (each
pair leaves out exactly one node). Hinted handoff, read repair and
anti-entropy then bring n3 up to date, but until they do an R = 1 read can be
stale. `quakectl chaos` measures this during a 2/3 split; the README's
"Stale reads and read availability by read quorum" section has the numbers.
