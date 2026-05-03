package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/arbhalerao/magpie/swim"
)

type memberView struct {
	ID          string    `json:"id"`
	Addr        string    `json:"addr"`
	State       string    `json:"state"`
	Incarnation uint64    `json:"incarnation"`
	ChangedAt   time.Time `json:"changed_at"`
}

type eventView struct {
	Seq         uint64    `json:"seq"`
	Time        time.Time `json:"time"`
	Event       string    `json:"event"`
	Member      string    `json:"member"`
	Incarnation uint64    `json:"incarnation"`
}

type nodeState struct {
	ID            string       `json:"id"`
	Reachable     bool         `json:"reachable"`
	Status        string       `json:"status"`
	Chaos         bool         `json:"chaos"`
	Loss          float64      `json:"loss"`
	IsolatedUntil time.Time    `json:"isolated_until"`
	Members       []memberView `json:"members"`
	Events        []eventView  `json:"events"`
}

type eventLog struct {
	mu    sync.Mutex
	seq   uint64
	items []eventView
	size  int
}

func newEventLog(size int) *eventLog {
	return &eventLog{size: size}
}

func (l *eventLog) add(e swim.MemberEvent) {
	l.note(e.Event.String(), e.Member.ID, e.Member.Incarnation)
}

func (l *eventLog) note(event, member string, incarnation uint64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.seq++
	l.items = append(l.items, eventView{Seq: l.seq, Time: time.Now(), Event: event, Member: member, Incarnation: incarnation})
	if len(l.items) > l.size {
		l.items = l.items[len(l.items)-l.size:]
	}
}

func (l *eventLog) list() []eventView {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]eventView(nil), l.items...)
}

type server struct {
	id      string
	agent   *agent
	events  *eventLog
	peerURL func(swim.Member) string
	client  *http.Client
}

func peerURLFor(httpAddr string) func(swim.Member) string {
	_, port, _ := net.SplitHostPort(httpAddr)
	return func(m swim.Member) string {
		host, _, _ := net.SplitHostPort(m.Addr)
		return "http://" + net.JoinHostPort(host, port)
	}
}

func (s *server) routes(ui http.Handler) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("GET /", ui)
	mux.HandleFunc("GET /api/members", s.handleMembers)
	mux.HandleFunc("GET /api/state", s.handleState)
	mux.HandleFunc("GET /api/cluster", s.handleCluster)
	mux.HandleFunc("POST /api/chaos/{action}", s.handleChaos)
	mux.HandleFunc("POST /api/nodes/{id}/chaos/{action}", s.handleRemoteChaos)
	return mux
}

func members(node *swim.Node) []memberView {
	ms := node.Members()
	out := make([]memberView, len(ms))
	for i, m := range ms {
		out[i] = memberView{ID: m.ID, Addr: m.Addr, State: m.State.String(), Incarnation: m.Incarnation, ChangedAt: m.ChangedAt}
	}
	return out
}

func (s *server) state() nodeState {
	node, faults, status := s.agent.current()
	st := nodeState{ID: s.id, Reachable: true, Status: status, Chaos: s.agent.chaos, Events: s.events.list()}
	if node != nil {
		st.Members = members(node)
	}
	if faults != nil {
		st.Loss, st.IsolatedUntil = faults.Faults()
	}
	return st
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(v)
}

func (s *server) handleMembers(w http.ResponseWriter, r *http.Request) {
	node, _, status := s.agent.current()
	if node == nil {
		http.Error(w, "node is "+status, http.StatusServiceUnavailable)
		return
	}
	writeJSON(w, members(node))
}

func (s *server) handleState(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, s.state())
}

func (s *server) handleCluster(w http.ResponseWriter, r *http.Request) {
	node, _, status := s.agent.current()
	if node == nil {
		http.Error(w, "node is "+status, http.StatusServiceUnavailable)
		return
	}

	var peers []swim.Member
	for _, m := range node.Members() {
		if m.ID != s.id {
			peers = append(peers, m)
		}
	}

	states := make([]nodeState, len(peers)+1)
	states[0] = s.state()
	var wg sync.WaitGroup
	for i, m := range peers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			states[i+1] = s.fetchState(r.Context(), m)
		}()
	}
	wg.Wait()

	sort.Slice(states, func(i, j int) bool { return states[i].ID < states[j].ID })
	writeJSON(w, map[string]any{"self": s.id, "nodes": states})
}

func (s *server) fetchState(ctx context.Context, m swim.Member) nodeState {
	down := nodeState{ID: m.ID}
	ctx, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.peerURL(m)+"/api/state", nil)
	if err != nil {
		return down
	}
	resp, err := s.client.Do(req)
	if err != nil {
		return down
	}
	defer resp.Body.Close()
	var st nodeState
	if resp.StatusCode != http.StatusOK || json.NewDecoder(resp.Body).Decode(&st) != nil || st.ID != m.ID {
		return down
	}
	return st
}

func chaosError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, errUp), errors.Is(err, errDown), errors.Is(err, errBusy):
		http.Error(w, err.Error(), http.StatusConflict)
	default:
		http.Error(w, err.Error(), http.StatusInternalServerError)
	}
}

func (s *server) handleChaos(w http.ResponseWriter, r *http.Request) {
	if !s.agent.chaos {
		http.Error(w, "chaos is off, start the node with -chaos", http.StatusForbidden)
		return
	}

	action := r.PathValue("action")
	switch action {
	case "start":
		if err := s.agent.start(); err != nil {
			chaosError(w, err)
			return
		}
		w.WriteHeader(http.StatusNoContent)
		return
	case "crash":
		if err := s.agent.crash(); err != nil {
			chaosError(w, err)
			return
		}
		w.WriteHeader(http.StatusNoContent)
		return
	case "leave":
		if node, _, _ := s.agent.current(); node == nil {
			chaosError(w, errDown)
			return
		}
		go s.agent.leave(2 * time.Second)
		w.WriteHeader(http.StatusAccepted)
		return
	}

	_, faults, _ := s.agent.current()
	if faults == nil {
		chaosError(w, errDown)
		return
	}
	switch action {
	case "isolate":
		secs, err := strconv.Atoi(r.URL.Query().Get("seconds"))
		if err != nil || secs <= 0 || secs > 60 {
			http.Error(w, "seconds must be between 1 and 60", http.StatusBadRequest)
			return
		}
		faults.Isolate(time.Duration(secs) * time.Second)
	case "loss":
		pct, err := strconv.Atoi(r.URL.Query().Get("percent"))
		if err != nil || pct < 0 || pct > 100 {
			http.Error(w, "percent must be between 0 and 100", http.StatusBadRequest)
			return
		}
		faults.SetLoss(float64(pct) / 100)
	default:
		http.Error(w, "unknown action", http.StatusNotFound)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *server) handleRemoteChaos(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if id == s.id {
		s.handleChaos(w, r)
		return
	}
	node, _, _ := s.agent.current()
	if node == nil {
		http.Error(w, "this node is down", http.StatusServiceUnavailable)
		return
	}
	var target *swim.Member
	for _, m := range node.Members() {
		if m.ID == id {
			target = &m
			break
		}
	}
	if target == nil {
		http.Error(w, "unknown node", http.StatusNotFound)
		return
	}

	url := fmt.Sprintf("%s/api/chaos/%s?%s", s.peerURL(*target), r.PathValue("action"), r.URL.RawQuery)
	req, err := http.NewRequestWithContext(r.Context(), http.MethodPost, url, nil)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	resp, err := s.client.Do(req)
	if err != nil {
		http.Error(w, "node unreachable", http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()
	w.WriteHeader(resp.StatusCode)
}
