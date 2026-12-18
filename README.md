# quake-mesh

A small replicated store for USGS earthquake events, written in Go. Nodes split
the world into 1-degree tiles with a consistent-hash ring, copy each write to
several replicas with a write quorum, and answer reads with a read quorum.

Work in progress. See [docs/DESIGN.md](docs/DESIGN.md) for the plan.
