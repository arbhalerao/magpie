package main

import (
	"encoding/json"
	"net/http"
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

func api(node *swim.Node) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/members", func(w http.ResponseWriter, r *http.Request) {
		members := node.Members()
		out := make([]memberView, len(members))
		for i, m := range members {
			out[i] = memberView{ID: m.ID, Addr: m.Addr, State: m.State.String(), Incarnation: m.Incarnation, ChangedAt: m.ChangedAt}
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(out)
	})
	return mux
}
