# Roadmap

The first session built the foundation on `main`: the USGS fetch tool and a
1,000-event extract, GeoJSON parsing and tiles, the consistent-hash ring, the
LWW store with id-alias merging, quorum replication over an HTTP API, an
in-process cluster, `quakectl run` and `quakectl bench`, and CI.

Everything else lands one pull request per item, in this order. Each item
comes with its own tests.

1. Seeded fault-injecting transport (`internal/chaos`). Done.
2. Hinted handoff for unreachable replicas. Done.
3. Read repair on quorum reads. Done.
4. Merkle-tree anti-entropy between replicas. Done.
5. LWW merge property tests and a derived-revision replay (labelled as derived). Done.
6. SWIM-style gossip membership with failure detection. Done.
7. Ring rebalancing and tile handoff on membership change. Done.
8. `quakectl chaos`: partition, heal and crash scenarios; convergence p50/p99
   over 50 seeds; lost acknowledged writes. Done.
9. Stale-read rate and read availability by quorum setting during a split. Done.
10. Live USGS feed polling with If-Modified-Since and backoff. Done.
11. Upstream load: tile-owned polling against independent pollers. Done.
12. `GET /query?bbox=&minmag=` and `/metrics`. Done.
13. OpenAPI 3 spec and a contract test. Done.
14. `quakectl serve`, Dockerfile and a 5-node docker compose cluster. Done.
15. `quakectl status` and `quakectl top`. Done.
16. Screenshots of `quakectl top` and the chaos timeline. Done.
17. Results on the full January 2024 month. Done.
18. Updated architecture diagram and module table. Done.
19. CHANGELOG.md and a README CI badge. Done.
20. "What I learned" and "Next steps" in the README. Done.
21. v1.0.0 release with binaries. Done.

Rules that carry over: every number in the README comes from a command in this
repo run on the committed or re-fetched USGS data; derived or synthetic data
is labelled as such; `go test -race ./...` passes before each merge.
