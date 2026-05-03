package main

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func fakeNode(t *testing.T, name string, hits *[]string) *httptest.Server {
	t.Helper()
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		*hits = append(*hits, name+" "+r.Method+" "+r.URL.RequestURI())
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"self":"`+name+`"}`)
	}))
	t.Cleanup(ts.Close)
	return ts
}

func TestDashboardFailsOverToNextNode(t *testing.T) {
	var hits []string
	down := httptest.NewServer(http.NotFoundHandler())
	down.Close()
	up := fakeNode(t, "n2", &hits)

	d := newDashboard([]string{down.URL, up.URL})
	h := d.routes(http.NotFoundHandler())

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/cluster", nil))
	if rec.Code != http.StatusOK || rec.Body.String() != `{"self":"n2"}` {
		t.Fatalf("got %d %q", rec.Code, rec.Body.String())
	}

	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/nodes/n5/chaos/loss?percent=10", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("chaos status = %d", rec.Code)
	}
	if want := "n2 POST /api/nodes/n5/chaos/loss?percent=10"; hits[len(hits)-1] != want {
		t.Fatalf("forwarded %q, want %q", hits[len(hits)-1], want)
	}
}

func TestDashboardSticksWithWorkingNode(t *testing.T) {
	var hits []string
	a, b := fakeNode(t, "n1", &hits), fakeNode(t, "n2", &hits)
	d := newDashboard([]string{a.URL, b.URL})
	d.last = b.URL

	rec := httptest.NewRecorder()
	d.routes(http.NotFoundHandler()).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/cluster", nil))
	if len(hits) != 1 || hits[0] != "n2 GET /api/cluster" {
		t.Fatalf("hits = %v", hits)
	}
}

func TestDashboardAllDown(t *testing.T) {
	down := httptest.NewServer(http.NotFoundHandler())
	down.Close()
	rec := httptest.NewRecorder()
	newDashboard([]string{down.URL}).routes(http.NotFoundHandler()).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/cluster", nil))
	if rec.Code != http.StatusBadGateway {
		t.Fatalf("status = %d", rec.Code)
	}
}

func TestDashboardExpandsHostnames(t *testing.T) {
	var hits []string
	ts := fakeNode(t, "n1", &hits)
	_, port, _ := strings.Cut(ts.URL, "127.0.0.1:")
	d := newDashboard([]string{"http://localhost:" + port})

	found := false
	for _, u := range d.candidates() {
		if u == ts.URL {
			found = true
		}
	}
	if !found {
		t.Fatalf("candidates = %v, want %s among them", d.candidates(), ts.URL)
	}
}
