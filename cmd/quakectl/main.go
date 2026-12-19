// Command quakectl runs and measures quake-mesh clusters.
//
//	quakectl run   [flags]   replay a USGS extract into an in-process cluster and verify it
//	quakectl bench [flags]   measure quorum write and read latency over HTTP
//	quakectl chaos [flags]   run seeded partition, heal and crash scenarios
//	quakectl poll  [flags]   poll the live USGS feed, each node keeping its primary tiles
//	quakectl load  [flags]   count feed requests and events transferred per polling strategy
//	quakectl serve [flags]   run one node of a multi-process cluster
//	quakectl replay [flags]  write the extract into a running multi-process cluster
//	quakectl status [flags]  print one node's view of the cluster
//	quakectl top   [flags]   live view: ring ownership, node table, Merkle-root agreement
//	quakectl version         print the release version
package main

import (
	"fmt"
	"io"
	"os"
)

const defaultData = "testdata/usgs_2024-01_m2.5_first1000.geojson"

// version is set at release build time with
// -ldflags "-X main.version=v1.0.0" (see scripts/release.sh).
var version = "dev"

func main() {
	if err := dispatch(os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "quakectl:", err)
		os.Exit(1)
	}
}

func dispatch(args []string, out io.Writer) error {
	if len(args) == 0 {
		usage(out)
		return fmt.Errorf("missing subcommand")
	}
	switch args[0] {
	case "run":
		_, err := runCmd(args[1:], out)
		return err
	case "bench":
		_, err := benchCmd(args[1:], out)
		return err
	case "chaos":
		_, err := chaosCmd(args[1:], out)
		return err
	case "poll":
		_, err := pollCmd(args[1:], out)
		return err
	case "load":
		_, err := loadCmd(args[1:], out)
		return err
	case "serve":
		return serveCmd(args[1:], out)
	case "replay":
		_, err := replayCmd(args[1:], out)
		return err
	case "status":
		return statusCmd(args[1:], out)
	case "top":
		return topCmd(args[1:], out)
	case "version", "-version", "--version":
		fmt.Fprintln(out, "quakectl", version)
		return nil
	case "help", "-h", "--help":
		usage(out)
		return nil
	default:
		usage(out)
		return fmt.Errorf("unknown subcommand %q", args[0])
	}
}

func usage(w io.Writer) {
	fmt.Fprint(w, `usage: quakectl <command> [flags]

commands:
  run     replay a USGS extract into an in-process cluster and verify it
  bench   measure quorum write and read latency over HTTP
  chaos   run seeded partition, heal and crash scenarios and measure convergence
  poll    poll the live USGS feed; each node keeps the events in its primary tiles
  load    count requests per hour and events transferred: independent pollers
          against tile-filtered and feed-owned polling of a recorded feed
  serve   run one node: -id n1 -addr :7001 -peers n1=http://n1:7001,n2=...
  replay  write the extract, in origin-time order, into a running cluster:
          -peers n1=http://...,n2=... -from 0 -count 500 -through n1,n2
  status  print one node's view: -addr http://localhost:7001
  top     live cluster view (ring ownership, node state, event count,
          replica lag, Merkle-root agreement): -peers n1=http://...,n2=...
  version print the release version
`)
}
