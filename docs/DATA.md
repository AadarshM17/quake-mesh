# Data

quake-mesh stores real earthquake events published by the US Geological Survey.
No account, key or sign-in is needed.

## Sources

| Source | URL | Licence | Retrieved |
|---|---|---|---|
| USGS Earthquake Catalog, FDSN Event Web Service, GeoJSON query for January 2024, M2.5+ | https://earthquake.usgs.gov/fdsnws/event/1/query?format=geojson&starttime=2024-01-01&endtime=2024-02-01&minmagnitude=2.5 | US Government work, public domain (USGS) | 2026-12-18 |
| FDSN Event service documentation (parameters and fields) | https://earthquake.usgs.gov/fdsnws/event/1/ | US Government work, public domain (USGS) | 2026-12-18 |
| USGS real-time summary feed, past day (planned live mode, not used yet) | https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/all_day.geojson | US Government work, public domain (USGS) | not yet fetched |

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

## Re-fetching

```sh
go run ./cmd/fetchusgs                                            # rebuild the committed extract
go run ./cmd/fetchusgs -limit 0 -out data/usgs_2024-01_m2.5.geojson  # full month, not committed
```

USGS revises events over time (magnitudes, review status, merged ids), so a
later fetch can differ from the committed file. Tests always use the committed
file.
