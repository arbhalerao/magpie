package sim

import (
	"sync"
	"sync/atomic"
	"time"

	"github.com/arbhalerao/magpie/transport"
)

type Heartbeats struct {
	Net      *transport.Network
	Sent     atomic.Int64
	Verdicts atomic.Int64

	nodes []*hbNode
	done  chan struct{}
	wg    sync.WaitGroup
}

type hbNode struct {
	tr    transport.Transport
	peers []string

	mu   sync.Mutex
	last map[string]time.Time
	dead map[string]bool
}

func StartHeartbeats(size int, seed uint64, period time.Duration, missed int) (*Heartbeats, error) {
	h := &Heartbeats{Net: transport.NewNetwork(seed), done: make(chan struct{})}
	ids := make([]string, size)
	for i := range ids {
		ids[i] = ID(i)
	}
	now := time.Now()
	for _, id := range ids {
		tr, err := h.Net.Listen(id)
		if err != nil {
			h.Stop()
			return nil, err
		}
		n := &hbNode{tr: tr, last: map[string]time.Time{}, dead: map[string]bool{}}
		for _, p := range ids {
			if p != id {
				n.peers = append(n.peers, p)
				n.last[p] = now
			}
		}
		h.nodes = append(h.nodes, n)
	}
	for _, n := range h.nodes {
		h.wg.Add(2)
		go h.recv(n)
		go h.beat(n, period, time.Duration(missed)*period)
	}
	return h, nil
}

func (h *Heartbeats) recv(n *hbNode) {
	defer h.wg.Done()
	for p := range n.tr.Packets() {
		n.mu.Lock()
		n.last[p.From] = time.Now()
		n.dead[p.From] = false
		n.mu.Unlock()
	}
}

func (h *Heartbeats) beat(n *hbNode, period, limit time.Duration) {
	defer h.wg.Done()
	t := time.NewTicker(period)
	defer t.Stop()
	for {
		select {
		case <-h.done:
			return
		case <-t.C:
			for _, p := range n.peers {
				h.Sent.Add(1)
				n.tr.Send(p, []byte{1})
			}
			now := time.Now()
			n.mu.Lock()
			for _, p := range n.peers {
				if !n.dead[p] && now.Sub(n.last[p]) > limit {
					n.dead[p] = true
					h.Verdicts.Add(1)
				}
			}
			n.mu.Unlock()
		}
	}
}

func (h *Heartbeats) Stop() {
	select {
	case <-h.done:
		return
	default:
		close(h.done)
	}
	for _, n := range h.nodes {
		n.tr.Close()
	}
	h.wg.Wait()
}
