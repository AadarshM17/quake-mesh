package api

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/AadarshM17/quake-mesh/internal/replicate"
	"github.com/AadarshM17/quake-mesh/internal/ring"
	"github.com/AadarshM17/quake-mesh/internal/store"
)

// BenchmarkStatus measures one GET /cluster/status on a five-member ring
// with 128 virtual nodes per member, called straight on the handler.
func BenchmarkStatus(b *testing.B) {
	rg := ring.New(128, "n1", "n2", "n3", "n4", "n5")
	coord := &replicate.Coordinator{Self: "n1", Ring: rg, Local: store.New(), Config: replicate.DefaultConfig}
	h := (&Server{Coord: coord}).Handler()
	req := httptest.NewRequest(http.MethodGet, "/cluster/status", nil)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			b.Fatalf("status %d", rec.Code)
		}
	}
}
