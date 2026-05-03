package main

import (
	"encoding/json"
	"io"
	"log/slog"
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
	cfg := swim.DefaultConfig(id)
	cfg.ProbeInterval = 50 * time.Millisecond
	cfg.ProbeTimeout = 20 * time.Millisecond
	cfg.SuspicionMult = 2
	cfg.SyncInterval = 200 * time.Millisecond
	events := newEventLog(50)
	a := &agent{
		log:    slog.New(slog.NewTextHandler(io.Discard, nil)),
		cfg:    cfg,
		chaos:  chaos,
		listen: func() (transport.Transport, error) { return net.Listen(id) },
		events: events,
	}
	if err := a.start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { a.crash() })
	return &server{
		id:      id,
		agent:   a,
		events:  events,
		peerURL: func(m swim.Member) string { return "http://unused" },
		client:  &http.Client{Timeout: time.Second},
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

func memberState(s *server, id string) string {
	node, _, _ := s.agent.current()
	if node == nil {
		return ""
	}
	for _, m := range node.Members() {
		if m.ID == id {
			return m.State.String()
		}
	}
	return ""
}

func waitFor(t *testing.T, cond func() bool, msg string) {
	t.Helper()
	for deadline := time.Now().Add(3 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		if cond() {
			return
		}
	}
	t.Fatal(msg)
}

func TestCrashAndStart(t *testing.T) {
	net := transport.NewNetwork(1)
	a, b := testServer(t, net, "n1", true), testServer(t, net, "n2", true)
	bNode, _, _ := b.agent.current()
	if err := bNode.Join([]string{"n1"}, time.Second); err != nil {
		t.Fatal(err)
	}

	if rec := do(t, b, http.MethodPost, "/api/chaos/crash"); rec.Code != http.StatusNoContent {
		t.Fatalf("crash: status = %d", rec.Code)
	}
	if rec := do(t, b, http.MethodGet, "/api/members"); rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("members while crashed: status = %d", rec.Code)
	}
	for _, path := range []string{"/api/chaos/crash", "/api/chaos/loss?percent=10", "/api/chaos/leave"} {
		if rec := do(t, b, http.MethodPost, path); rec.Code != http.StatusConflict {
			t.Fatalf("%s while crashed: status = %d", path, rec.Code)
		}
	}
	var st nodeState
	json.NewDecoder(do(t, b, http.MethodGet, "/api/state").Body).Decode(&st)
	if st.Status != statusCrashed || st.Members != nil {
		t.Fatalf("state while crashed = %+v", st)
	}
	waitFor(t, func() bool { return memberState(a, "n2") == "dead" }, "n1 never declared n2 dead")

	b.agent.seeds = []string{"n1"}
	if rec := do(t, b, http.MethodPost, "/api/chaos/start"); rec.Code != http.StatusNoContent {
		t.Fatalf("start: status = %d", rec.Code)
	}
	if rec := do(t, b, http.MethodPost, "/api/chaos/start"); rec.Code != http.StatusConflict {
		t.Fatalf("second start: status = %d", rec.Code)
	}
	waitFor(t, func() bool { return memberState(a, "n2") == "alive" }, "n2 never came back after start")
}

func TestLeaveThenStart(t *testing.T) {
	s := testServer(t, transport.NewNetwork(1), "n1", true)
	if rec := do(t, s, http.MethodPost, "/api/chaos/leave"); rec.Code != http.StatusAccepted {
		t.Fatalf("leave: status = %d", rec.Code)
	}
	waitFor(t, func() bool { _, _, st := s.agent.current(); return st == statusLeft }, "never left")
	if rec := do(t, s, http.MethodPost, "/api/chaos/start"); rec.Code != http.StatusNoContent {
		t.Fatalf("start after leave: status = %d", rec.Code)
	}
}

func TestClusterGathersPeerViews(t *testing.T) {
	net := transport.NewNetwork(1)
	a, b := testServer(t, net, "n1", true), testServer(t, net, "n2", true)
	if node, _, _ := b.agent.current(); node.Join([]string{"n1"}, time.Second) != nil {
		t.Fatal("n2 could not join n1")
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
	if _, faults, _ := b.agent.current(); faults == nil {
		t.Fatal("peer has no faults")
	} else if loss, _ := faults.Faults(); loss != 0.2 {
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
