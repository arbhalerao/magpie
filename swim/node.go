package swim

import (
	"math/rand/v2"
	"sync"
	"time"

	"github.com/arbhalerao/magpie/transport"
)

type Config struct {
	ID             string
	ProbeInterval  time.Duration
	ProbeTimeout   time.Duration
	IndirectChecks int
	SuspicionMult  int
}

func DefaultConfig(id string) Config {
	return Config{
		ID:             id,
		ProbeInterval:  time.Second,
		ProbeTimeout:   500 * time.Millisecond,
		IndirectChecks: 3,
		SuspicionMult:  4,
	}
}

type MemberEvent struct {
	Event  Event
	Member Member
}

type Node struct {
	cfg    Config
	tr     transport.Transport
	table  *Table
	events chan MemberEvent

	mu      sync.Mutex
	rng     *rand.Rand
	seq     uint32
	pending map[uint32]chan struct{}

	stop     chan struct{}
	stopOnce sync.Once
	wg       sync.WaitGroup
}

func New(cfg Config, tr transport.Transport) *Node {
	return &Node{
		cfg:     cfg,
		tr:      tr,
		table:   NewTable(cfg.ID, tr.LocalAddr(), time.Now()),
		events:  make(chan MemberEvent, 256),
		rng:     rand.New(rand.NewPCG(rand.Uint64(), rand.Uint64())),
		pending: map[uint32]chan struct{}{},
		stop:    make(chan struct{}),
	}
}

func (n *Node) Start() {
	n.wg.Add(2)
	go n.recvLoop()
	go n.probeLoop()
}

func (n *Node) Stop() {
	n.stopOnce.Do(func() {
		close(n.stop)
		n.tr.Close()
		n.wg.Wait()
	})
}

func (n *Node) Members() []Member {
	return n.table.Members()
}

func (n *Node) Events() <-chan MemberEvent {
	return n.events
}

func (n *Node) recvLoop() {
	defer n.wg.Done()
	for p := range n.tr.Packets() {
		m, err := Decode(p.Data)
		if err != nil {
			continue
		}
		n.handle(m, p.From)
	}
}

func (n *Node) handle(m Message, from string) {
	switch m.Type {
	case MsgPing:
		n.send(from, Message{Type: MsgAck, Seq: m.Seq, From: n.cfg.ID})
	case MsgAck:
		n.ack(m.Seq)
	}
}

func (n *Node) probeLoop() {
	defer n.wg.Done()
	t := time.NewTicker(n.cfg.ProbeInterval)
	defer t.Stop()
	for {
		select {
		case <-n.stop:
			return
		case <-t.C:
			if m, ok := n.nextTarget(); ok {
				n.probe(m)
			}
		}
	}
}

func (n *Node) nextTarget() (Member, bool) {
	var candidates []Member
	for _, m := range n.table.Members() {
		if m.ID != n.cfg.ID && (m.State == Alive || m.State == Suspect) {
			candidates = append(candidates, m)
		}
	}
	if len(candidates) == 0 {
		return Member{}, false
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	return candidates[n.rng.IntN(len(candidates))], true
}

func (n *Node) probe(m Member) {
	seq := n.nextSeq()
	acked := n.await(seq)
	defer n.forget(seq)

	n.send(m.Addr, Message{Type: MsgPing, Seq: seq, From: n.cfg.ID})
	if n.wait(acked, n.cfg.ProbeTimeout) || n.stopped() {
		return
	}
	n.apply(Update{ID: m.ID, Addr: m.Addr, State: Suspect, Incarnation: m.Incarnation})
}

func (n *Node) apply(u Update) Event {
	ev, _ := n.table.Apply(u, time.Now())
	if ev != EventNone {
		m, _ := n.table.Get(u.ID)
		select {
		case n.events <- MemberEvent{Event: ev, Member: m}:
		default:
		}
	}
	return ev
}

func (n *Node) send(addr string, m Message) {
	b, _, err := Encode(m, MaxPacketSize)
	if err != nil {
		return
	}
	n.tr.Send(addr, b)
}

func (n *Node) nextSeq() uint32 {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.seq++
	return n.seq
}

func (n *Node) await(seq uint32) chan struct{} {
	ch := make(chan struct{}, 1)
	n.mu.Lock()
	n.pending[seq] = ch
	n.mu.Unlock()
	return ch
}

func (n *Node) forget(seq uint32) {
	n.mu.Lock()
	delete(n.pending, seq)
	n.mu.Unlock()
}

func (n *Node) ack(seq uint32) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if ch, ok := n.pending[seq]; ok {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

func (n *Node) wait(ch chan struct{}, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ch:
		return true
	case <-t.C:
		return false
	case <-n.stop:
		return false
	}
}

func (n *Node) stopped() bool {
	select {
	case <-n.stop:
		return true
	default:
		return false
	}
}
