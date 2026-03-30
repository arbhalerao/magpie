package transport

import (
	"math/rand/v2"
	"sync"
	"time"
)

const memQueueSize = 1024

type Network struct {
	mu      sync.Mutex
	rng     *rand.Rand
	nodes   map[string]*Mem
	loss    float64
	minLat  time.Duration
	maxLat  time.Duration
	blocked map[[2]string]bool
}

func NewNetwork(seed uint64) *Network {
	return &Network{
		rng:     rand.New(rand.NewPCG(seed, seed)),
		nodes:   map[string]*Mem{},
		blocked: map[[2]string]bool{},
	}
}

func (n *Network) Listen(addr string) (*Mem, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if _, ok := n.nodes[addr]; ok {
		return nil, ErrAddrInUse
	}
	m := &Mem{net: n, addr: addr, ch: make(chan Packet, memQueueSize)}
	n.nodes[addr] = m
	return m, nil
}

func (n *Network) SetLoss(p float64) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.loss = p
}

func (n *Network) SetLatency(min, max time.Duration) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.minLat, n.maxLat = min, max
}

func (n *Network) Partition(a, b []string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	for _, x := range a {
		for _, y := range b {
			n.blocked[[2]string{x, y}] = true
			n.blocked[[2]string{y, x}] = true
		}
	}
}

func (n *Network) Heal() {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.blocked = map[[2]string]bool{}
}

func (n *Network) route(from, to string) (*Mem, time.Duration, bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	dst, ok := n.nodes[to]
	if !ok || n.blocked[[2]string{from, to}] {
		return nil, 0, false
	}
	if n.loss > 0 && n.rng.Float64() < n.loss {
		return nil, 0, false
	}
	d := n.minLat
	if n.maxLat > n.minLat {
		d += time.Duration(n.rng.Int64N(int64(n.maxLat - n.minLat)))
	}
	return dst, d, true
}

func (n *Network) remove(addr string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	delete(n.nodes, addr)
}

type Mem struct {
	net    *Network
	addr   string
	mu     sync.Mutex
	closed bool
	ch     chan Packet
}

func (m *Mem) Send(addr string, b []byte) error {
	m.mu.Lock()
	closed := m.closed
	m.mu.Unlock()
	if closed {
		return ErrClosed
	}

	dst, delay, ok := m.net.route(m.addr, addr)
	if !ok {
		return nil
	}
	p := Packet{From: m.addr, Data: append([]byte(nil), b...)}
	if delay == 0 {
		dst.deliver(p)
		return nil
	}
	time.AfterFunc(delay, func() { dst.deliver(p) })
	return nil
}

func (m *Mem) deliver(p Packet) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return
	}
	select {
	case m.ch <- p:
	default:
	}
}

func (m *Mem) Packets() <-chan Packet {
	return m.ch
}

func (m *Mem) LocalAddr() string {
	return m.addr
}

func (m *Mem) Close() error {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil
	}
	m.closed = true
	close(m.ch)
	m.mu.Unlock()
	m.net.remove(m.addr)
	return nil
}
