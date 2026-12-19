// Command fetchusgs downloads earthquake events from the USGS FDSN Event Web
// Service and writes them as GeoJSON.
//
// By default it fetches January 2024, magnitude 2.5 and up, keeps the earliest
// -limit events by origin time and drops properties the project does not use,
// so the committed test extract stays small. The full response can be kept
// with -raw.
//
//	go run ./cmd/fetchusgs -out testdata/usgs_2024-01_m2.5_first1000.geojson
//	go run ./cmd/fetchusgs -limit 0 -out data/usgs_2024-01_m2.5.geojson
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"time"
)

// version is set at release build time with
// -ldflags "-X main.version=v1.0.0" (see scripts/release.sh).
var version = "dev"

const endpoint = "https://earthquake.usgs.gov/fdsnws/event/1/query"

// keep lists the feature properties copied into the extract.
var keep = []string{
	"mag", "place", "time", "updated", "status", "net", "code",
	"ids", "sources", "magType", "type", "title",
}

type feature struct {
	Type       string                     `json:"type"`
	Properties map[string]json.RawMessage `json:"properties"`
	Geometry   json.RawMessage            `json:"geometry"`
	ID         string                     `json:"id"`
}

type collection struct {
	Type     string                     `json:"type"`
	Metadata map[string]json.RawMessage `json:"metadata"`
	Features []feature                  `json:"features"`
}

func main() {
	start := flag.String("start", "2024-01-01", "starttime (UTC date)")
	end := flag.String("end", "2024-02-01", "endtime (UTC date, exclusive)")
	minmag := flag.String("minmag", "2.5", "minimum magnitude")
	limit := flag.Int("limit", 1000, "keep the earliest N events by origin time (0 = all)")
	raw := flag.Bool("raw", false, "write the response unchanged (ignores -limit)")
	out := flag.String("out", "testdata/usgs_2024-01_m2.5_first1000.geojson", "output file")
	showVersion := flag.Bool("version", false, "print the release version and exit")
	flag.Parse()
	if *showVersion {
		fmt.Println("fetchusgs", version)
		return
	}

	q := url.Values{}
	q.Set("format", "geojson")
	q.Set("starttime", *start)
	q.Set("endtime", *end)
	q.Set("minmagnitude", *minmag)
	src := endpoint + "?" + q.Encode()

	body, err := get(src)
	if err != nil {
		log.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Dir(*out), 0o755); err != nil {
		log.Fatal(err)
	}
	if *raw {
		if err := os.WriteFile(*out, body, 0o644); err != nil {
			log.Fatal(err)
		}
		fmt.Printf("wrote %d bytes to %s\n", len(body), *out)
		return
	}

	var fc collection
	if err := json.Unmarshal(body, &fc); err != nil {
		log.Fatalf("decode response: %v", err)
	}
	total := len(fc.Features)
	sort.SliceStable(fc.Features, func(i, j int) bool {
		return originTime(fc.Features[i]) < originTime(fc.Features[j])
	})
	if *limit > 0 && len(fc.Features) > *limit {
		fc.Features = fc.Features[:*limit]
	}
	for i := range fc.Features {
		slim := make(map[string]json.RawMessage, len(keep))
		for _, k := range keep {
			if v, ok := fc.Features[i].Properties[k]; ok {
				slim[k] = v
			}
		}
		fc.Features[i].Properties = slim
	}
	meta := map[string]json.RawMessage{}
	setJSON(meta, "source", src)
	setJSON(meta, "retrieved", time.Now().UTC().Format(time.RFC3339))
	setJSON(meta, "licence", "US Government work, public domain (USGS)")
	setJSON(meta, "responseCount", total)
	setJSON(meta, "count", len(fc.Features))
	setJSON(meta, "note", "earliest features by origin time; properties trimmed to the fields quake-mesh reads")
	fc.Metadata = meta

	f, err := os.Create(*out)
	if err != nil {
		log.Fatal(err)
	}
	enc := json.NewEncoder(f)
	enc.SetIndent("", " ")
	if err := enc.Encode(fc); err != nil {
		log.Fatal(err)
	}
	if err := f.Close(); err != nil {
		log.Fatal(err)
	}
	fmt.Printf("kept %d of %d events, wrote %s\n", len(fc.Features), total, *out)
}

func get(u string) ([]byte, error) {
	req, err := http.NewRequest(http.MethodGet, u, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", "quake-mesh-fetchusgs/0.1")
	client := &http.Client{Timeout: 60 * time.Second}
	var lastErr error
	for attempt := 0; attempt < 4; attempt++ {
		if attempt > 0 {
			time.Sleep(time.Duration(1<<attempt) * time.Second)
		}
		resp, err := client.Do(req)
		if err != nil {
			lastErr = err
			continue
		}
		body, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil {
			lastErr = err
			continue
		}
		if resp.StatusCode != http.StatusOK {
			lastErr = fmt.Errorf("GET %s: %s", u, resp.Status)
			if resp.StatusCode < 500 && resp.StatusCode != http.StatusTooManyRequests {
				return nil, lastErr
			}
			continue
		}
		return body, nil
	}
	return nil, lastErr
}

func originTime(f feature) int64 {
	var t int64
	_ = json.Unmarshal(f.Properties["time"], &t)
	return t
}

func setJSON(m map[string]json.RawMessage, k string, v any) {
	b, _ := json.Marshal(v)
	m[k] = b
}
