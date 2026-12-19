package api

import (
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"sync"
)

// metrics counts what a node's handlers did since it started.
type metrics struct {
	mu       sync.Mutex
	requests map[reqKey]int // by route pattern and status code
	quorum   map[string]int // quorum failures by operation
}

type reqKey struct {
	route string
	code  int
}

// quorumOps are the client operations that can fail for want of replicas;
// /metrics lists each, zero or not.
var quorumOps = []string{"read", "write", "query"}

func newMetrics() *metrics {
	return &metrics{requests: map[reqKey]int{}, quorum: map[string]int{}}
}

func (m *metrics) request(route string, code int) {
	m.mu.Lock()
	m.requests[reqKey{route, code}]++
	m.mu.Unlock()
}

func (m *metrics) quorumFailure(op string) {
	m.mu.Lock()
	m.quorum[op]++
	m.mu.Unlock()
}

// statusWriter remembers the status code a handler wrote.
type statusWriter struct {
	http.ResponseWriter
	code int
}

func (w *statusWriter) WriteHeader(code int) {
	if w.code == 0 {
		w.code = code
	}
	w.ResponseWriter.WriteHeader(code)
}

func (w *statusWriter) Write(b []byte) (int, error) {
	if w.code == 0 {
		w.code = http.StatusOK
	}
	return w.ResponseWriter.Write(b)
}

// count wraps mux so every request is counted under the pattern that
// served it ("unmatched" when none did) and the status code it got.
func (s *Server) count(mux *http.ServeMux) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, route := mux.Handler(r)
		if route == "" {
			route = "unmatched"
		}
		sw := &statusWriter{ResponseWriter: w}
		mux.ServeHTTP(sw, r)
		if sw.code == 0 {
			sw.code = http.StatusOK
		}
		s.m().request(route, sw.code)
	})
}

func (s *Server) m() *metrics {
	s.metricsOnce.Do(func() { s.metrics = newMetrics() })
	return s.metrics
}

// metricsPage serves GET /metrics in the Prometheus text format: request
// counts, quorum failures, and the hint and read-repair counters.
func (s *Server) metricsPage(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	s.writeMetrics(w)
}

func (s *Server) writeMetrics(w io.Writer) {
	m := s.m()
	m.mu.Lock()
	keys := make([]reqKey, 0, len(m.requests))
	for k := range m.requests {
		keys = append(keys, k)
	}
	reqs := make(map[reqKey]int, len(m.requests))
	for k, v := range m.requests {
		reqs[k] = v
	}
	quorum := make(map[string]int, len(m.quorum))
	for k, v := range m.quorum {
		quorum[k] = v
	}
	m.mu.Unlock()
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].route != keys[j].route {
			return keys[i].route < keys[j].route
		}
		return keys[i].code < keys[j].code
	})

	node := label(s.Coord.Self)
	head := func(name, typ, help string) {
		fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s %s\n", name, help, name, typ)
	}
	head("quakemesh_http_requests_total", "counter", "HTTP requests this node served, by route pattern and status code.")
	for _, k := range keys {
		fmt.Fprintf(w, "quakemesh_http_requests_total{node=%s,route=%s,code=\"%d\"} %d\n", node, label(k.route), k.code, reqs[k])
	}
	head("quakemesh_quorum_failures_total", "counter", "Client reads, writes and box queries this node coordinated that failed because too few replicas answered.")
	for _, op := range quorumOps {
		fmt.Fprintf(w, "quakemesh_quorum_failures_total{node=%s,op=%q} %d\n", node, op, quorum[op])
	}
	if s.Coord.Hints != nil {
		hs := s.Coord.Hints.Stats()
		head("quakemesh_hints_pending", "gauge", "Hinted writes waiting for their replica.")
		fmt.Fprintf(w, "quakemesh_hints_pending{node=%s} %d\n", node, hs.Pending)
		for _, c := range []struct {
			name, help string
			v          int
		}{
			{"quakemesh_hints_stored_total", "Hints added for writes a replica missed.", hs.Stored},
			{"quakemesh_hints_delivered_total", "Hints a replica accepted on redelivery.", hs.Delivered},
			{"quakemesh_hints_dropped_total", "Hints refused because the queue was full.", hs.Dropped},
		} {
			head(c.name, "counter", c.help)
			fmt.Fprintf(w, "%s{node=%s} %d\n", c.name, node, c.v)
		}
	}
	if s.Coord.Repair != nil {
		rs := s.Coord.Repair.Stats()
		for _, c := range []struct {
			name, help string
			v          int
		}{
			{"quakemesh_read_repair_reads_total", "Quorum reads that found a stale or missing replica.", rs.Reads},
			{"quakemesh_read_repair_writes_total", "Repair writes a replica accepted.", rs.Repaired},
			{"quakemesh_read_repair_failed_total", "Repair writes that failed.", rs.Failed},
		} {
			head(c.name, "counter", c.help)
			fmt.Fprintf(w, "%s{node=%s} %d\n", c.name, node, c.v)
		}
	}
}

// label quotes a label value, escaping backslash, double quote and newline.
func label(v string) string {
	return `"` + strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`).Replace(v) + `"`
}
