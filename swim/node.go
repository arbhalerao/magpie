package swim

import (
	"errors"
	"math"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/arbhalerao/magpie/transport"
)

var ErrJoinTimeout = errors.New("swim: no seed answered before the join timeout")

type Config struct {
	ID             string
	ProbeInterval  time.Duration
	ProbeTimeout   time.Duration
	IndirectChecks int
	SuspicionMult  int
	RetransmitMult int
	SyncInterval   time.Duration
	ReapAfter      time.Duration
}

func DefaultConfig(id string) Config {
	return Config{
		ID:             id,
		ProbeInterval:  time.Second,
		ProbeTimeout:   500 * time.Millisecond,
		IndirectChecks: 3,
		SuspicionMult:  4,
		RetransmitMult: 4,
		SyncInterval:   30 * time.Second,
		ReapAfter:      2 * time.Minute,
	}
}

type relay struct {
	addr string
	seq  uint32
}

type MemberEvent struct {
	Event  Event
	Member Member
}

type Node struct {
	cfg    Config
	tr     transport.Transport
	table  *Table
	gossip *queue
	events chan MemberEvent

	mu      sync.Mutex
	rng     *rand.Rand
	seq     uint32
	pending map[uint32]chan struct{}
	relays  map[uint32]relay
	timers  map[string]*time.Timer
	synced  map[string]uint32
	order   []string
	next    int

	joined   chan struct{}
	joinOnce sync.Once

	stop     chan struct{}
	stopOnce sync.Once
	wg       sync.WaitGroup
}

func New(cfg Config, tr transport.Transport) *Node {
	return &Node{
		cfg:     cfg,
		tr:      tr,
		table:   NewTable(cfg.ID, tr.LocalAddr(), time.Now()),
		gossip:  newQueue(),
		events:  make(chan MemberEvent, 256),
		rng:     rand.New(rand.NewPCG(rand.Uint64(), rand.Uint64())),
		pending: map[uint32]chan struct{}{},
		relays:  map[uint32]relay{},
		timers:  map[string]*time.Timer{},
		synced:  map[string]uint32{},
		joined:  make(chan struct{}),
		stop:    make(chan struct{}),
	}
}

func (n *Node) Start() {
	n.wg.Add(2)
	go n.recvLoop()
	go n.probeLoop()
	if n.cfg.SyncInterval > 0 {
		n.wg.Add(1)
		go n.syncLoop()
	}
}

func (n *Node) Join(seeds []string, timeout time.Duration) error {
	if len(seeds) == 0 {
		return nil
	}
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	retry := time.NewTicker(n.cfg.ProbeInterval)
	defer retry.Stop()
	for {
		for _, addr := range seeds {
			n.requestSync(addr)
		}
		select {
		case <-n.joined:
			return nil
		case <-deadline.C:
			return ErrJoinTimeout
		case <-n.stop:
			return ErrJoinTimeout
		case <-retry.C:
		}
	}
}

func (n *Node) Stop() {
	n.stopOnce.Do(func() {
		close(n.stop)
		n.tr.Close()
		n.wg.Wait()
		n.mu.Lock()
		for id, t := range n.timers {
			t.Stop()
			delete(n.timers, id)
		}
		n.mu.Unlock()
	})
}

func (n *Node) Leave(timeout time.Duration) {
	u := n.table.Leave(time.Now())
	n.gossip.push(u)

	deadline := time.Now().Add(timeout)
	for n.gossip.has(u) && time.Now().Before(deadline) && !n.stopped() {
		time.Sleep(n.cfg.ProbeInterval / 4)
	}
	n.Stop()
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
		fullState := m.Type == MsgSyncReq || m.Type == MsgSync
		for _, u := range m.Updates {
			if fullState && u.State == Dead {
				u.State = Suspect
			}
			n.apply(u)
		}
		n.handle(m, p.From)
	}
}

func (n *Node) handle(m Message, from string) {
	switch m.Type {
	case MsgPing:
		n.send(from, Message{Type: MsgAck, Seq: m.Seq, From: n.cfg.ID})
	case MsgPingReq:
		n.relayPing(m, from)
	case MsgAck:
		n.ack(m.Seq)
	case MsgSyncReq:
		if n.firstSyncChunk(m.From, m.Seq) {
			n.sendState(from, MsgSync, m.Seq)
		}
	case MsgSync:
		if m.From != n.cfg.ID {
			n.joinOnce.Do(func() { close(n.joined) })
		}
	}
}

func (n *Node) syncLoop() {
	defer n.wg.Done()
	t := time.NewTicker(n.cfg.SyncInterval)
	defer t.Stop()
	for {
		select {
		case <-n.stop:
			return
		case <-t.C:
			if peers := n.helpers("", 1); len(peers) == 1 {
				n.requestSync(peers[0].Addr)
			}
			if m, ok := n.randomDead(); ok {
				n.requestSync(m.Addr)
			}
		}
	}
}

func (n *Node) randomDead() (Member, bool) {
	var dead []Member
	for _, m := range n.table.Members() {
		if m.State == Dead {
			dead = append(dead, m)
		}
	}
	if len(dead) == 0 {
		return Member{}, false
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	return dead[n.rng.IntN(len(dead))], true
}

func (n *Node) firstSyncChunk(from string, seq uint32) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	if last, ok := n.synced[from]; ok && last == seq {
		return false
	}
	n.synced[from] = seq
	return true
}

func (n *Node) requestSync(addr string) {
	n.sendState(addr, MsgSyncReq, n.nextSeq())
}

func (n *Node) sendState(addr string, typ MsgType, seq uint32) {
	var state []Update
	for _, m := range n.table.Members() {
		state = append(state, Update{ID: m.ID, Addr: m.Addr, State: m.State, Incarnation: m.Incarnation})
	}
	for len(state) > 0 {
		b, packed, err := Encode(Message{Type: typ, Seq: seq, From: n.cfg.ID, Updates: state}, MaxPacketSize)
		if err != nil || packed == 0 {
			return
		}
		n.tr.Send(addr, b)
		state = state[packed:]
	}
}

func (n *Node) relayPing(m Message, from string) {
	seq := n.nextSeq()
	n.mu.Lock()
	n.relays[seq] = relay{addr: from, seq: m.Seq}
	n.mu.Unlock()
	time.AfterFunc(n.cfg.ProbeInterval, func() {
		n.mu.Lock()
		delete(n.relays, seq)
		n.mu.Unlock()
	})
	n.send(m.TargetAddr, Message{Type: MsgPing, Seq: seq, From: n.cfg.ID})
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
			n.reap()
		}
	}
}

func (n *Node) reap() {
	if n.cfg.ReapAfter <= 0 {
		return
	}
	gone := n.table.Reap(time.Now().Add(-n.cfg.ReapAfter))
	if len(gone) == 0 {
		return
	}
	n.mu.Lock()
	for _, m := range gone {
		delete(n.synced, m.ID)
	}
	n.mu.Unlock()
	for _, m := range gone {
		select {
		case n.events <- MemberEvent{Event: EventRemove, Member: m}:
		default:
		}
	}
}

func probeable(m Member) bool {
	return m.State == Alive || m.State == Suspect
}

func (n *Node) nextTarget() (Member, bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	rebuilt := false
	for {
		if n.next >= len(n.order) {
			if rebuilt {
				return Member{}, false
			}
			n.reshuffle()
			rebuilt = true
			continue
		}
		id := n.order[n.next]
		n.next++
		if m, ok := n.table.Get(id); ok && probeable(m) {
			return m, true
		}
	}
}

func (n *Node) reshuffle() {
	n.order = n.order[:0]
	for _, m := range n.table.Members() {
		if m.ID != n.cfg.ID && probeable(m) {
			n.order = append(n.order, m.ID)
		}
	}
	n.rng.Shuffle(len(n.order), func(i, j int) { n.order[i], n.order[j] = n.order[j], n.order[i] })
	n.next = 0
}

func (n *Node) addToOrder(id string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	pos := n.next + n.rng.IntN(len(n.order)-n.next+1)
	n.order = append(n.order, "")
	copy(n.order[pos+1:], n.order[pos:])
	n.order[pos] = id
}

func (n *Node) helpers(target string, k int) []Member {
	var out []Member
	for _, m := range n.table.Members() {
		if m.ID != n.cfg.ID && m.ID != target && m.State == Alive {
			out = append(out, m)
		}
	}
	n.mu.Lock()
	n.rng.Shuffle(len(out), func(i, j int) { out[i], out[j] = out[j], out[i] })
	n.mu.Unlock()
	return out[:min(k, len(out))]
}

func (n *Node) probe(m Member) {
	seq := n.nextSeq()
	acked := n.await(seq)
	defer n.forget(seq)

	n.send(m.Addr, Message{Type: MsgPing, Seq: seq, From: n.cfg.ID})
	if n.wait(acked, n.cfg.ProbeTimeout) || n.stopped() {
		return
	}

	helpers := n.helpers(m.ID, n.cfg.IndirectChecks)
	for _, h := range helpers {
		n.send(h.Addr, Message{Type: MsgPingReq, Seq: seq, From: n.cfg.ID, Target: m.ID, TargetAddr: m.Addr})
	}
	if len(helpers) > 0 && (n.wait(acked, n.cfg.ProbeInterval-n.cfg.ProbeTimeout) || n.stopped()) {
		return
	}
	n.apply(Update{ID: m.ID, Addr: m.Addr, State: Suspect, Incarnation: m.Incarnation})
}

func (n *Node) apply(u Update) Event {
	ev, out := n.table.Apply(u, time.Now())
	if ev != EventNone {
		n.gossip.push(out)
	}
	switch ev {
	case EventNone:
	case EventSuspect:
		n.startSuspicion(u)
	case EventJoin, EventRecover:
		n.cancelSuspicion(u.ID)
		n.addToOrder(u.ID)
	default:
		n.cancelSuspicion(u.ID)
	}
	if ev != EventNone {
		m, _ := n.table.Get(u.ID)
		select {
		case n.events <- MemberEvent{Event: ev, Member: m}:
		default:
		}
	}
	return ev
}

func (n *Node) startSuspicion(u Update) {
	if n.stopped() {
		return
	}
	dead := Update{ID: u.ID, Addr: u.Addr, State: Dead, Incarnation: u.Incarnation}
	t := time.AfterFunc(n.suspicionTimeout(), func() { n.apply(dead) })
	n.mu.Lock()
	if old, ok := n.timers[u.ID]; ok {
		old.Stop()
	}
	n.timers[u.ID] = t
	n.mu.Unlock()
}

func (n *Node) cancelSuspicion(id string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if t, ok := n.timers[id]; ok {
		t.Stop()
		delete(n.timers, id)
	}
}

func (n *Node) suspicionTimeout() time.Duration {
	scale := math.Max(1, math.Log10(float64(n.table.Live())))
	return time.Duration(float64(n.cfg.SuspicionMult) * scale * float64(n.cfg.ProbeInterval))
}

func (n *Node) retransmitLimit() int {
	return n.cfg.RetransmitMult * int(math.Ceil(math.Log10(float64(n.table.Live()+1))))
}

func (n *Node) send(addr string, m Message) {
	m.Updates = n.gossip.ordered(MaxPacketSize / minUpdateSize)
	b, packed, err := Encode(m, MaxPacketSize)
	if err != nil {
		return
	}
	n.gossip.markSent(m.Updates[:packed], n.retransmitLimit())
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
	ch, mine := n.pending[seq]
	r, relayed := n.relays[seq]
	delete(n.relays, seq)
	n.mu.Unlock()

	if mine {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
	if relayed {
		n.send(r.addr, Message{Type: MsgAck, Seq: r.seq, From: n.cfg.ID})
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
