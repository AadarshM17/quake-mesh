package api

import (
	"bufio"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/AadarshM17/quake-mesh/internal/antientropy"
	"github.com/AadarshM17/quake-mesh/internal/gossip"
	"github.com/AadarshM17/quake-mesh/internal/replicate"
	"github.com/AadarshM17/quake-mesh/internal/ring"
	"github.com/AadarshM17/quake-mesh/internal/store"
)

const specFile = "../../api/openapi.yaml"

// untested lists status codes the spec may declare without the contract
// test producing them: 500 needs a failure other than a missed quorum or
// a bad request, which no handler can be driven into from outside.
var untested = map[int]bool{http.StatusInternalServerError: true}

var specMethods = map[string]bool{"get": true, "put": true, "post": true, "delete": true, "patch": true, "head": true, "options": true}

// parseSpec reads the operations of an OpenAPI file and the status codes
// each declares, keyed like a ServeMux pattern ("GET /events/{id}"). It
// understands the layout api/openapi.yaml keeps to (two-space indents;
// paths, methods, responses and quoted codes at depths 1 to 4 under
// paths:) rather than YAML in general, and fails on anything else at
// those depths, so the file cannot drift into a shape it would misread.
func parseSpec(path string) (map[string]map[int]bool, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	ops := map[string]map[int]bool{}
	var inPaths, inResponses bool
	var curPath, curOp string
	sc := bufio.NewScanner(f)
	for n := 1; sc.Scan(); n++ {
		line := sc.Text()
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}
		indent := len(line) - len(strings.TrimLeft(line, " "))
		if indent == 0 {
			inPaths = trimmed == "paths:"
			continue
		}
		if !inPaths || indent > 8 || indent%2 != 0 {
			continue
		}
		key, _, ok := strings.Cut(trimmed, ":")
		if !ok || strings.HasPrefix(trimmed, "- ") {
			continue // list items and block text below a key
		}
		switch indent {
		case 2:
			if !strings.HasPrefix(key, "/") {
				return nil, fmt.Errorf("line %d: %q under paths is not a path", n, key)
			}
			curPath, curOp, inResponses = key, "", false
		case 4:
			curOp, inResponses = "", false
			if specMethods[key] {
				curOp = strings.ToUpper(key) + " " + curPath
				if ops[curOp] != nil {
					return nil, fmt.Errorf("line %d: %s declared twice", n, curOp)
				}
				ops[curOp] = map[int]bool{}
			}
		case 6:
			inResponses = curOp != "" && key == "responses"
		case 8:
			if !inResponses {
				continue
			}
			code, err := strconv.Atoi(strings.Trim(key, `'"`))
			if err != nil || !strings.HasPrefix(key, "'") {
				return nil, fmt.Errorf("line %d: response key %s of %s is not a quoted status code", n, key, curOp)
			}
			ops[curOp][code] = true
		}
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}
	for op, codes := range ops {
		if len(codes) == 0 {
			return nil, fmt.Errorf("%s declares no responses", op)
		}
	}
	return ops, nil
}

func TestParseSpecRejectsUnquotedCodes(t *testing.T) {
	p := t.TempDir() + "/spec.yaml"
	os.WriteFile(p, []byte("paths:\n  /a:\n    get:\n      responses:\n        200:\n          description: ok\n"), 0o644)
	if _, err := parseSpec(p); err == nil {
		t.Fatal("unquoted status code accepted")
	}
	os.WriteFile(p, []byte("paths:\n  /a:\n    get:\n      responses:\n        '200':\n          description: ok\n    post:\n      summary: x\n"), 0o644)
	if _, err := parseSpec(p); err == nil || !strings.Contains(err.Error(), "POST /a declares no responses") {
		t.Fatalf("operation without responses: %v", err)
	}
}

// Every route the server registers is in api/openapi.yaml and every
// operation there is registered.
func TestSpecMatchesRoutes(t *testing.T) {
	spec, err := parseSpec(specFile)
	if err != nil {
		t.Fatal(err)
	}
	registered := map[string]bool{}
	for _, rt := range (&Server{}).routes() {
		registered[rt.pattern] = true
		if spec[rt.pattern] == nil {
			t.Errorf("route %s is not in %s", rt.pattern, specFile)
		}
	}
	for op := range spec {
		if !registered[op] {
			t.Errorf("%s documents %s, which the server does not register", specFile, op)
		}
	}
}

// Drive every route through each status code the spec declares for it
// (except those in untested), then check from the nodes' own request
// counters that every route and code a handler produced is in the spec,
// and that every declared code was produced.
func TestContract(t *testing.T) {
	spec, err := parseSpec(specFile)
	if err != nil {
		t.Fatal(err)
	}

	ids := []string{"n1", "n2", "n3"}
	tc := newTestCluster(t, ids...)
	servers := map[string]*Server{}
	for _, id := range ids {
		coord := &replicate.Coordinator{Self: id, Ring: tc.ring, Local: tc.stores[id], Transport: tc.client, Config: replicate.DefaultConfig}
		s := &Server{Coord: coord, Gossip: gossip.New(id, ids, tc.client, gossip.Config{Seed: 1})}
		if id == "n1" {
			s.AE = &antientropy.Node{Self: id, Ring: tc.ring, N: 3, Local: tc.stores[id]}
		}
		tc.servers[id].Config.Handler = s.Handler()
		servers[id] = s
	}
	// A node with neither anti-entropy nor gossip, for their 404s.
	off := &Server{Coord: &replicate.Coordinator{Self: "off", Ring: ring.New(64, ids...), Local: store.New(), Transport: tc.client, Config: replicate.DefaultConfig}}
	offSrv := httptest.NewServer(off.Handler())
	t.Cleanup(offSrv.Close)
	servers["off"] = off
	gone := httptest.NewServer(http.NotFoundHandler())
	gone.Close()
	tc.client.SetPeer("gone", gone.URL)

	event, _ := json.Marshal(noto())
	type call struct {
		node, method, path, body string
		want                     int
	}
	do := func(c call) {
		t.Helper()
		base := offSrv.URL
		if c.node != "off" {
			base = tc.servers[c.node].URL
		}
		req, _ := http.NewRequest(c.method, base+c.path, strings.NewReader(c.body))
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != c.want {
			t.Errorf("%s %s on %s: %d, want %d", c.method, c.path, c.node, resp.StatusCode, c.want)
		}
	}
	box := "?bbox=137,37,137.5,37.5"
	for _, c := range []call{
		{"n1", "PUT", "/events/us6000m0xl", string(event), 200},
		{"n1", "PUT", "/events/a", `{"id":"b","lat":1,"lon":1}`, 400},
		{"n1", "GET", "/events/us6000m0xl?tile=37_137", "", 200},
		{"n1", "GET", "/events/a", "", 400},
		{"n1", "GET", "/events/nope?tile=0_0", "", 404},
		{"n1", "PUT", "/replica/events/x", `{"event":{"id":"x","lat":1.5,"lon":1.5,"tile":"1_1","updated":1},"origin":"n1"}`, 200},
		{"n1", "PUT", "/replica/events/a", `{"event":{"id":"b"}}`, 400},
		{"n1", "GET", "/replica/events/us6000m0xl", "", 200},
		{"n1", "GET", "/replica/events/nope", "", 404},
		{"n1", "GET", "/tiles/37_137/events", "", 200},
		{"n1", "GET", "/query" + box + "&minmag=7", "", 200},
		{"n1", "GET", "/query", "", 400},
		{"n1", "GET", "/replica/query" + box, "", 200},
		{"n1", "GET", "/replica/query", "", 400},
		{"n1", "GET", "/cluster/status", "", 200},
		{"n1", "GET", "/merkle/n2", "", 200},
		{"n1", "GET", "/merkle/n9", "", 404},
		{"n1", "GET", "/merkle/n2/children?level=1&i=0", "", 200},
		{"n1", "GET", "/merkle/n2/children?level=x&i=0", "", 400},
		{"n1", "GET", "/merkle/n9/children?level=1&i=0", "", 404},
		{"n1", "GET", "/merkle/n2/leaves?i=0", "", 200},
		{"n1", "GET", "/merkle/n2/leaves", "", 400},
		{"n1", "GET", "/merkle/n9/leaves?i=0", "", 404},
		{"off", "GET", "/merkle/n2", "", 404},
		{"n1", "POST", "/gossip/ping", `{"from":"n2"}`, 200},
		{"n1", "POST", "/gossip/ping", `{"members":[{"id":"n2","state":"gone"}]}`, 400},
		{"off", "POST", "/gossip/ping", `{"from":"n2"}`, 404},
		{"n1", "POST", "/gossip/ping-req?target=n2", `{"from":"n3"}`, 200},
		{"n1", "POST", "/gossip/ping-req", `{"from":"n3"}`, 400},
		{"n1", "POST", "/gossip/ping-req?target=gone", `{"from":"n3"}`, 504},
		{"off", "POST", "/gossip/ping-req?target=n2", `{"from":"n3"}`, 404},
		{"n1", "GET", "/metrics", "", 200},
	} {
		do(c)
	}
	// With two of three replicas down, quorum operations get 503.
	tc.servers["n2"].Close()
	tc.servers["n3"].Close()
	do(call{"n1", "PUT", "/events/us6000m0xl", string(event), 503})
	do(call{"n1", "GET", "/events/us6000m0xl?tile=37_137", "", 503})
	do(call{"n1", "GET", "/query" + box, "", 503})

	seen := map[string]map[int]bool{}
	for _, s := range servers {
		m := s.m()
		m.mu.Lock()
		for k := range m.requests {
			if seen[k.route] == nil {
				seen[k.route] = map[int]bool{}
			}
			seen[k.route][k.code] = true
		}
		m.mu.Unlock()
	}
	for route, codes := range seen {
		if route == "unmatched" {
			continue
		}
		for code := range codes {
			if !spec[route][code] {
				t.Errorf("%s returned %d, which %s does not declare", route, code, specFile)
			}
		}
	}
	ops := make([]string, 0, len(spec))
	for op := range spec {
		ops = append(ops, op)
	}
	sort.Strings(ops)
	for _, op := range ops {
		for code := range spec[op] {
			if !untested[code] && !seen[op][code] {
				t.Errorf("%s declares %d for %s, but the test never produced it", specFile, code, op)
			}
		}
	}
}
