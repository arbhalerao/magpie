package swim

import (
	"sort"
	"sync"
	"time"
)

type Table struct {
	mu      sync.Mutex
	self    string
	members map[string]*Member
	live    int
}

func NewTable(id, addr string, now time.Time) *Table {
	return &Table{
		self: id,
		members: map[string]*Member{
			id: {ID: id, Addr: addr, State: Alive, ChangedAt: now},
		},
		live: 1,
	}
}

func isLive(s State) bool {
	return s == Alive || s == Suspect
}

func (t *Table) Self() Member {
	t.mu.Lock()
	defer t.mu.Unlock()
	return *t.members[t.self]
}

func (t *Table) Get(id string) (Member, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	m, ok := t.members[id]
	if !ok {
		return Member{}, false
	}
	return *m, true
}

func (t *Table) Members() []Member {
	t.mu.Lock()
	defer t.mu.Unlock()
	out := make([]Member, 0, len(t.members))
	for _, m := range t.members {
		out = append(out, *m)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

func (t *Table) Live() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.live
}

func (t *Table) Reap(before time.Time) []Member {
	t.mu.Lock()
	defer t.mu.Unlock()
	var gone []Member
	for id, m := range t.members {
		if id != t.self && (m.State == Dead || m.State == Left) && m.ChangedAt.Before(before) {
			gone = append(gone, *m)
			delete(t.members, id)
		}
	}
	return gone
}

func (t *Table) Leave(now time.Time) Update {
	t.mu.Lock()
	defer t.mu.Unlock()
	me := t.members[t.self]
	if isLive(me.State) {
		t.live--
	}
	me.State = Left
	me.ChangedAt = now
	return Update{ID: me.ID, Addr: me.Addr, State: Left, Incarnation: me.Incarnation}
}

func (t *Table) Apply(u Update, now time.Time) (Event, Update) {
	t.mu.Lock()
	defer t.mu.Unlock()

	if u.ID == t.self {
		return t.applySelf(u)
	}

	m, ok := t.members[u.ID]
	if !ok {
		if u.State != Alive {
			return EventNone, Update{}
		}
		t.members[u.ID] = &Member{ID: u.ID, Addr: u.Addr, State: Alive, Incarnation: u.Incarnation, ChangedAt: now}
		t.live++
		return EventJoin, u
	}

	if !accepts(*m, u) {
		return EventNone, Update{}
	}

	ev := transition(m.State, u.State)
	if m.State != u.State {
		m.ChangedAt = now
	}
	if isLive(m.State) != isLive(u.State) {
		if isLive(u.State) {
			t.live++
		} else {
			t.live--
		}
	}
	if u.State == Alive && u.Addr != "" {
		m.Addr = u.Addr
	}
	m.State = u.State
	m.Incarnation = u.Incarnation
	return ev, u
}

func (t *Table) applySelf(u Update) (Event, Update) {
	me := t.members[t.self]
	if me.State == Left {
		return EventNone, Update{}
	}
	if u.State == Alive {
		return EventNone, Update{}
	}
	if u.Incarnation < me.Incarnation {
		return EventNone, Update{}
	}
	me.Incarnation = u.Incarnation + 1
	return EventRefute, Update{ID: me.ID, Addr: me.Addr, State: Alive, Incarnation: me.Incarnation}
}
