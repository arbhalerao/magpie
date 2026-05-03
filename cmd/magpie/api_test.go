package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/arbhalerao/magpie/swim"
	"github.com/arbhalerao/magpie/transport"
)

func testServer(t *testing.T, net *transport.Network, id string, chaos bool) *server {
	t.Helper()
	mem, err := net.Listen(id)
	if err != nil {
		t.Fatal(err)
	}
	var tr transport.Transport = mem
	var faults *transport.Faulty
	if chaos {
		faults = transport.NewFaulty(mem)
		tr = faults
	}
	cfg := swim.DefaultConfig(id)
	cfg.ProbeInterval = 50 * time.Millisecond
	cfg.ProbeTimeout = 20 * time.Millisecond
	node := swim.New(cfg, tr)
	node.Start()
	t.Cleanup(node.Stop)
	return &server{
		id:      id,
		node:    node,
		faults:  faults,
		events:  newEventLog(10),
		peerURL: func(m swim.Member) string { return "http://unused" },
		client:  &http.Client{Timeout: time.Second},
		exit:    func(int) {},
	}
}

func do(t *testing.T, s *server, method, path string) *httptest.ResponseRecorder {
	t.Helper()
	rec := httptest.NewRecorder()
	s.routes(http.NotFoundHandler()).ServeHTTP(rec, httptest.NewRequest(method, path, nil))
	return rec
}

func TestMembersEndpoint(t *testing.T) {
	s := testServer(t, transport.NewNetwork(1), "n1", false)
	rec := do(t, s, http.MethodGet, "/api/members")

	var got []memberView
	if err := json.NewDecoder(rec.Body).Decode(&got); err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].ID != "n1" || got[0].Addr != "n1" || got[0].State != "alive" {
		t.Fatalf("members = %+v", got)
	}
}

func TestChaosOffByDefault(t *testing.T) {
	s := testServer(t, transport.NewNetwork(1), "n1", false)
	if rec := do(t, s, http.MethodPost, "/api/chaos/loss?percent=10"); rec.Code != http.StatusForbidden {
		t.Fatalf("status = %d", rec.Code)
	}
}

func TestChaosActions(t *testing.T) {
	s := testServer(t, transport.NewNetwork(1), "n1", true)

	if rec := do(t, s, http.MethodPost, "/api/chaos/loss?percent=30"); rec.Code != http.StatusNoContent {
		t.Fatalf("loss: status = %d", rec.Code)
	}
	if rec := do(t, s, http.MethodPost, "/api/chaos/isolate?seconds=5"); rec.Code != http.StatusNoContent {
		t.Fatalf("isolate: status = %d", rec.Code)
	}

	var st nodeState
	json.NewDecoder(do(t, s, http.MethodGet, "/api/state").Body).Decode(&st)
	if !st.Chaos || st.Loss != 0.3 || time.Until(st.IsolatedUntil) < 4*time.Second {
		t.Fatalf("state = %+v", st)
	}

	for _, path := range []string{"/api/chaos/loss?percent=101", "/api/chaos/isolate?seconds=0", "/api/chaos/explode"} {
		if rec := do(t, s, http.MethodPost, path); rec.Code < 400 {
			t.Fatalf("%s: status = %d", path, rec.Code)
		}
	}
}

func TestChaosCrashExits(t *testing.T) {
	s := testServer(t, transport.NewNetwork(1), "n1", true)
	code := make(chan int, 1)
	s.exit = func(c int) { code <- c }

	do(t, s, http.MethodPost, "/api/chaos/crash")
	select {
	case c := <-code:
		if c != 1 {
			t.Fatalf("exit code = %d", c)
		}
	case <-time.After(time.Second):
		t.Fatal("crash did not exit")
	}
}

func TestClusterGathersPeerViews(t *testing.T) {
	net := transport.NewNetwork(1)
	a, b := testServer(t, net, "n1", true), testServer(t, net, "n2", true)
	if err := b.node.Join([]string{"n1"}, time.Second); err != nil {
		t.Fatal(err)
	}

	peer := httptest.NewServer(b.routes(http.NotFoundHandler()))
	defer peer.Close()
	a.peerURL = func(m swim.Member) string { return peer.URL }

	var got struct {
		Self  string      `json:"self"`
		Nodes []nodeState `json:"nodes"`
	}
	json.NewDecoder(do(t, a, http.MethodGet, "/api/cluster").Body).Decode(&got)

	if got.Self != "n1" || len(got.Nodes) != 2 {
		t.Fatalf("cluster = %+v", got)
	}
	if !got.Nodes[1].Reachable || got.Nodes[1].ID != "n2" || len(got.Nodes[1].Members) != 2 {
		t.Fatalf("peer view = %+v", got.Nodes[1])
	}

	if rec := do(t, a, http.MethodPost, "/api/nodes/n2/chaos/loss?percent=20"); rec.Code != http.StatusNoContent {
		t.Fatalf("forwarded chaos: status = %d", rec.Code)
	}
	if loss, _ := b.faults.Faults(); loss != 0.2 {
		t.Fatalf("peer loss = %v", loss)
	}
}

func TestDefaultAdvertiseKeepsExplicitHost(t *testing.T) {
	got, err := defaultAdvertise("10.0.0.5:7946")
	if err != nil || got != "10.0.0.5:7946" {
		t.Fatalf("got %q, %v", got, err)
	}
}

func TestServesUI(t *testing.T) {
	s := testServer(t, transport.NewNetwork(1), "n1", false)
	rec := httptest.NewRecorder()
	s.routes(uiHandler()).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "<title>magpie</title>") {
		t.Fatalf("status = %d", rec.Code)
	}
}

func TestExpandSeedsSkipsSelf(t *testing.T) {
	got := expandSeeds([]string{"127.0.0.1:7946", "127.0.0.2:7946", "bad"}, "127.0.0.1:7946")
	if len(got) != 1 || got[0] != "127.0.0.2:7946" {
		t.Fatalf("seeds = %v", got)
	}
}

func TestDefaultIDFallsBackToHostname(t *testing.T) {
	host, _ := os.Hostname()
	if got := defaultID("192.0.2.1:7946"); got != host {
		t.Fatalf("id = %q, want hostname %q", got, host)
	}
}

func TestComposeNamePattern(t *testing.T) {
	for name, want := range map[string]string{"deploy-node-3": "3", "magpie-node-12": "12", "localhost": "", "my-laptop": ""} {
		m := composeName.FindStringSubmatch(name)
		got := ""
		if m != nil {
			got = m[1]
		}
		if got != want {
			t.Fatalf("%s: got %q, want %q", name, got, want)
		}
	}
}
