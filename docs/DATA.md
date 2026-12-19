# Data

quake-mesh stores real earthquake events published by the US Geological Survey.
No account, key or sign-in is needed.

## Sources

| Source | URL | Licence | Retrieved |
|---|---|---|---|
| USGS Earthquake Catalog, FDSN Event Web Service, GeoJSON query for January 2024, M2.5+ | https://earthquake.usgs.gov/fdsnws/event/1/query?format=geojson&starttime=2024-01-01&endtime=2024-02-01&minmagnitude=2.5 | US Government work, public domain (USGS) | 2026-12-18 |
| FDSN Event service documentation (parameters and fields) | https://earthquake.usgs.gov/fdsnws/event/1/ | US Government work, public domain (USGS) | 2026-12-18 |
| USGS real-time summary feed, past day (live mode, `quakectl poll`; not committed) | https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/all_day.geojson | US Government work, public domain (USGS) | 2026-12-19 |

## Committed extract

`testdata/usgs_2024-01_m2.5_first1000.geojson` holds the 1,000 earliest events
(by origin time) of the January 2024 query. On 2026-12-18 the query returned
2,249 events. The extract keeps the GeoJSON layout of the USGS response but only
these properties: `mag`, `place`, `time`, `updated`, `status`, `net`, `code`,
`ids`, `sources`, `magType`, `type`, `title`. Its `metadata` block records the
source URL, retrieval time and the response count.

Facts about the extract (counted from the file):

- 1,000 features: 993 `earthquake`, 6 `mining explosion`, 1 `explosion`.
- Magnitudes from 2.5 to 7.5 (the 7.5 is the 1 January Noto, Japan earthquake).
- 299 features list more than one network id in `ids`, meaning USGS already
  merged reports from several seismic networks into that event.
- The events fall in 515 distinct 1-degree tiles.

The historical query returns only the latest revision of each event, so the
extract contains no older revisions. Any older revision used in a later test or
replay will be derived from these records and labelled as derived.

## Live feed

`go run ./cmd/quakectl poll -polls 2 -every 10s` fetched the past-day summary
feed on 2026-12-19 at 08:04 UTC, once per node for 5 nodes, then again 10 s
later with `If-Modified-Since`:

- First round: 5 replies of 200, each with `Last-Modified: Sat, 19 Dec 2026
  08:03:30 GMT` and 201 features, all parsed (0 skipped).
- Second round: 5 replies of 304 and no body.
- Each event was kept by exactly one node, its tile's primary: 26, 28, 36,
  46 and 65 events on n1 to n5.

Nothing from the live feed is committed: it covers only the last 24 hours and
changes every minute, so a later run sees different events. The feed has the
same GeoJSON layout as the query above, so the same parser reads both, and
the poller tests serve the committed extract as a stand-in feed. No key or
sign-in is needed; requests carry the User-Agent `quake-mesh-feed/0.1`.

## Recorded feed

`quakectl load` serves a past-day feed rebuilt from the committed extract
(`feed.Recording`): at a simulated time t it holds the extract's events with
origin time in the 24 hours before t. It is derived from the historical
query, not a capture of the live feed, and nothing new is downloaded or
committed for it. The extract's events run from 2024-01-01 00:03:15 to
2024-01-16 15:36:40 UTC; the default start is 2024-01-02 00:00 UTC, and
one simulated hour from there sees 115 distinct events.

## Full month

`go run ./cmd/fetchusgs -limit 0 -out data/usgs_2024-01_m2.5.geojson` keeps
all events of the query, with the same trimmed properties. It is not
committed (`data/` is ignored); the full-month tests skip without it and a
CI job fetches it. Fetched again on 2026-12-19, it held the same 2,249
events as on 2026-12-18; the two files differ only in `retrieved`. Counted
from the file:

- 2,249 features: 2,234 `earthquake`, 14 `mining explosion`, 1 `explosion`.
- Magnitudes from 2.5 to 7.5; origin times from 2024-01-01 00:03:15 to
  2024-01-31 23:52:27 UTC.
- 791 features list more than one network id; no two features share one.
- The events fall in 869 distinct 1-degree tiles.

Results on it are in the README under "The full January 2024 month".

## Re-fetching

```sh
go run ./cmd/fetchusgs                                            # rebuild the committed extract
go run ./cmd/fetchusgs -limit 0 -out data/usgs_2024-01_m2.5.geojson  # full month, not committed
```

USGS revises events over time (magnitudes, review status, merged ids), so a
later fetch can differ from the committed file. Tests always use the committed
file.
