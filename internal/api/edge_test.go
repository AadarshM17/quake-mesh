package api

import (
	"io"
	"net/http"
	"strings"
	"testing"
)

// TestPutEventRejectsIncompleteBodies sends empty, partial and malformed
// bodies to PUT /events/{id}. Each must be a 400 and leave every store
// empty: a body without updated, time, lat or lon used to decode to zeros
// and be stored as an event at 0,0 with LWW clock 0, and anything after
// the first JSON value was ignored.
func TestPutEventRejectsIncompleteBodies(t *testing.T) {
	tc := newTestCluster(t, "n1", "n2", "n3")
	full := `{"id":"a","time":1704093009476,"updated":1704093009476,"lat":1,"lon":2}`
	cases := []struct{ name, body string }{
		{"empty", ``},
		{"null", `null`},
		{"empty object", `{}`},
		{"no updated", `{"id":"a","time":1,"lat":1,"lon":2}`},
		{"no time", `{"id":"a","updated":1,"lat":1,"lon":2}`},
		{"no lat", `{"id":"a","time":1,"updated":1,"lon":2}`},
		{"no lon", `{"id":"a","time":1,"updated":1,"lat":1}`},
		{"null updated", `{"id":"a","time":1,"updated":null,"lat":1,"lon":2}`},
		{"trailing object", full + `{"id":"b"}`},
		{"trailing text", full + ` trailing`},
		{"truncated second value", full + `{"x":`},
	}
	for _, c := range cases {
		req, _ := http.NewRequest("PUT", tc.servers["n1"].URL+"/events/a", strings.NewReader(c.body))
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusBadRequest {
			t.Errorf("%s: %q: status %d (%s), want 400", c.name, c.body, resp.StatusCode, strings.TrimSpace(string(body)))
		}
	}
	for n, st := range tc.stores {
		if got := len(st.All()); got != 0 {
			t.Errorf("%s stores %d events after rejected writes, want 0", n, got)
		}
	}

	// The complete body, with the newline json.Encoder appends, still works.
	req, _ := http.NewRequest("PUT", tc.servers["n1"].URL+"/events/a", strings.NewReader(full+"\n"))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("complete body: status %d, want 200", resp.StatusCode)
	}
}
