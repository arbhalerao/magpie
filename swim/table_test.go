package swim

import (
	"fmt"
	"math/rand/v2"
	"sort"
	"strings"
	"testing"
	"time"
)

var t0 = time.Unix(1_700_000_000, 0)

func tableWith(m *Member) *Table {
	t := NewTable("self", "10.0.0.1:7946", t0)
	if m != nil {
		t.members[m.ID] = m
	}
	return t
}

func TestApplyMergeRules(t *testing.T) {
	peer := func(s State, inc uint64) *Member {
		return &Member{ID: "n2", Addr: "10.0.0.2:7946", State: s, Incarnation: inc, ChangedAt: t0}
	}
	upd := func(s State, inc uint64) Update {
		return Update{ID: "n2", Addr: "10.0.0.2:7946", State: s, Incarnation: inc}
	}

	cases := []struct {
		name  string
		local *Member
		in    Update
		want  Event
	}{
		{"unknown alive joins", nil, upd(Alive, 0), EventJoin},
		{"unknown suspect ignored", nil, upd(Suspect, 3), EventNone},
		{"unknown dead ignored", nil, upd(Dead, 3), EventNone},
		{"unknown left ignored", nil, upd(Left, 3), EventNone},

		{"alive: older alive", peer(Alive, 5), upd(Alive, 4), EventNone},
		{"alive: same alive", peer(Alive, 5), upd(Alive, 5), EventNone},
		{"alive: newer alive", peer(Alive, 5), upd(Alive, 6), EventUpdate},
		{"alive: older suspect", peer(Alive, 5), upd(Suspect, 4), EventNone},
		{"alive: same suspect", peer(Alive, 5), upd(Suspect, 5), EventSuspect},
		{"alive: newer suspect", peer(Alive, 5), upd(Suspect, 6), EventSuspect},
		{"alive: older dead", peer(Alive, 5), upd(Dead, 4), EventNone},
		{"alive: same dead", peer(Alive, 5), upd(Dead, 5), EventDead},
		{"alive: newer dead", peer(Alive, 5), upd(Dead, 6), EventDead},
		{"alive: older left", peer(Alive, 5), upd(Left, 4), EventNone},
		{"alive: same left", peer(Alive, 5), upd(Left, 5), EventLeave},

		{"suspect: same alive", peer(Suspect, 5), upd(Alive, 5), EventNone},
		{"suspect: newer alive", peer(Suspect, 5), upd(Alive, 6), EventRecover},
		{"suspect: same suspect", peer(Suspect, 5), upd(Suspect, 5), EventNone},
		{"suspect: newer suspect", peer(Suspect, 5), upd(Suspect, 6), EventSuspect},
		{"suspect: older dead", peer(Suspect, 5), upd(Dead, 4), EventNone},
		{"suspect: same dead", peer(Suspect, 5), upd(Dead, 5), EventDead},
		{"suspect: same left", peer(Suspect, 5), upd(Left, 5), EventLeave},

		{"dead: same alive", peer(Dead, 5), upd(Alive, 5), EventNone},
		{"dead: newer alive", peer(Dead, 5), upd(Alive, 6), EventRecover},
		{"dead: newer suspect", peer(Dead, 5), upd(Suspect, 6), EventNone},
		{"dead: newer dead", peer(Dead, 5), upd(Dead, 6), EventNone},
		{"dead: same left", peer(Dead, 5), upd(Left, 5), EventLeave},

		{"left: same alive", peer(Left, 5), upd(Alive, 5), EventNone},
		{"left: newer alive rejoins", peer(Left, 5), upd(Alive, 6), EventJoin},
		{"left: newer suspect", peer(Left, 5), upd(Suspect, 6), EventNone},
		{"left: newer dead", peer(Left, 5), upd(Dead, 6), EventNone},
		{"left: newer left", peer(Left, 5), upd(Left, 6), EventNone},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tbl := tableWith(tc.local)
			got, out := tbl.Apply(tc.in, t0.Add(time.Second))
			if got != tc.want {
				t.Fatalf("event = %v, want %v", got, tc.want)
			}

			m, ok := tbl.Get("n2")
			if tc.want == EventNone {
				if out != (Update{}) {
					t.Fatalf("ignored update returned %+v", out)
				}
				if tc.local == nil {
					if ok {
						t.Fatalf("ignored update created member %+v", m)
					}
					return
				}
				if m.State != tc.local.State || m.Incarnation != tc.local.Incarnation {
					t.Fatalf("ignored update changed member to %v/%d", m.State, m.Incarnation)
				}
				return
			}

			if out != tc.in {
				t.Fatalf("gossip = %+v, want %+v", out, tc.in)
			}
			if m.State != tc.in.State || m.Incarnation != tc.in.Incarnation {
				t.Fatalf("member = %v/%d, want %v/%d", m.State, m.Incarnation, tc.in.State, tc.in.Incarnation)
			}
		})
	}
}

func TestApplyAboutSelf(t *testing.T) {
	cases := []struct {
		name    string
		selfInc uint64
		leaving bool
		in      Update
		want    Event
		wantInc uint64
	}{
		{"suspect at current incarnation", 3, false, Update{State: Suspect, Incarnation: 3}, EventRefute, 4},
		{"suspect ahead of us", 3, false, Update{State: Suspect, Incarnation: 7}, EventRefute, 8},
		{"stale suspect", 3, false, Update{State: Suspect, Incarnation: 2}, EventNone, 3},
		{"dead at current incarnation", 3, false, Update{State: Dead, Incarnation: 3}, EventRefute, 4},
		{"alive about self", 3, false, Update{State: Alive, Incarnation: 9}, EventNone, 3},
		{"left from an earlier run", 3, false, Update{State: Left, Incarnation: 3}, EventRefute, 4},
		{"suspect while leaving", 3, true, Update{State: Suspect, Incarnation: 3}, EventNone, 3},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tbl := tableWith(nil)
			tbl.members["self"].Incarnation = tc.selfInc
			if tc.leaving {
				tbl.Leave(t0)
			}
			tc.in.ID = "self"

			got, out := tbl.Apply(tc.in, t0)
			if got != tc.want {
				t.Fatalf("event = %v, want %v", got, tc.want)
			}
			me := tbl.Self()
			if me.Incarnation != tc.wantInc {
				t.Fatalf("incarnation = %d, want %d", me.Incarnation, tc.wantInc)
			}
			if got == EventRefute {
				want := Update{ID: "self", Addr: me.Addr, State: Alive, Incarnation: tc.wantInc}
				if out != want {
					t.Fatalf("refutation = %+v, want %+v", out, want)
				}
				if me.State != Alive {
					t.Fatalf("self state = %v after refuting", me.State)
				}
			}
		})
	}
}

func TestChangedAtOnlyMovesOnStateChange(t *testing.T) {
	tbl := tableWith(&Member{ID: "n2", State: Alive, Incarnation: 1, ChangedAt: t0})

	tbl.Apply(Update{ID: "n2", State: Alive, Incarnation: 2}, t0.Add(time.Second))
	if m, _ := tbl.Get("n2"); !m.ChangedAt.Equal(t0) {
		t.Fatalf("incarnation bump moved ChangedAt to %v", m.ChangedAt)
	}

	later := t0.Add(2 * time.Second)
	tbl.Apply(Update{ID: "n2", State: Suspect, Incarnation: 2}, later)
	if m, _ := tbl.Get("n2"); !m.ChangedAt.Equal(later) {
		t.Fatalf("ChangedAt = %v, want %v", m.ChangedAt, later)
	}
}

func TestRejoinUpdatesAddr(t *testing.T) {
	tbl := tableWith(&Member{ID: "n2", Addr: "10.0.0.2:7946", State: Dead, Incarnation: 4})

	tbl.Apply(Update{ID: "n2", Addr: "10.0.0.9:7946", State: Alive, Incarnation: 5}, t0)
	if m, _ := tbl.Get("n2"); m.Addr != "10.0.0.9:7946" {
		t.Fatalf("addr = %q after rejoin", m.Addr)
	}

	tbl.Apply(Update{ID: "n2", Addr: "10.0.0.7:7946", State: Suspect, Incarnation: 5}, t0)
	if m, _ := tbl.Get("n2"); m.Addr != "10.0.0.9:7946" {
		t.Fatalf("suspect update changed addr to %q", m.Addr)
	}
}

func TestLeave(t *testing.T) {
	tbl := tableWith(nil)
	tbl.members["self"].Incarnation = 2

	u := tbl.Leave(t0)
	want := Update{ID: "self", Addr: "10.0.0.1:7946", State: Left, Incarnation: 2}
	if u != want {
		t.Fatalf("leave = %+v, want %+v", u, want)
	}
	if tbl.Self().State != Left {
		t.Fatalf("self state = %v", tbl.Self().State)
	}
}

func TestMembersSortedCopies(t *testing.T) {
	tbl := tableWith(nil)
	for _, id := range []string{"n3", "n1", "n2"} {
		tbl.Apply(Update{ID: id, State: Alive}, t0)
	}

	ms := tbl.Members()
	ids := make([]string, len(ms))
	for i, m := range ms {
		ids[i] = m.ID
	}
	if got := strings.Join(ids, ","); got != "n1,n2,n3,self" {
		t.Fatalf("order = %s", got)
	}

	ms[0].State = Dead
	if m, _ := tbl.Get("n1"); m.State != Alive {
		t.Fatalf("Members returned a reference into the table")
	}
}

func TestConcurrentApply(t *testing.T) {
	tbl := tableWith(nil)
	done := make(chan struct{})
	for w := 0; w < 8; w++ {
		go func(w int) {
			for i := uint64(0); i < 200; i++ {
				tbl.Apply(Update{ID: "n2", State: State(i % 4), Incarnation: i}, t0)
				tbl.Members()
			}
			done <- struct{}{}
		}(w)
	}
	for w := 0; w < 8; w++ {
		<-done
	}
}

func TestReap(t *testing.T) {
	tbl := tableWith(nil)
	tbl.members["self"].State = Left
	tbl.members["self"].ChangedAt = t0
	for _, m := range []*Member{
		{ID: "old-dead", State: Dead, ChangedAt: t0},
		{ID: "old-left", State: Left, ChangedAt: t0},
		{ID: "new-dead", State: Dead, ChangedAt: t0.Add(time.Hour)},
		{ID: "old-suspect", State: Suspect, ChangedAt: t0},
		{ID: "old-alive", State: Alive, ChangedAt: t0},
	} {
		tbl.members[m.ID] = m
	}

	gone := tbl.Reap(t0.Add(time.Minute))
	var ids []string
	for _, m := range gone {
		ids = append(ids, m.ID)
	}
	sort.Strings(ids)
	if strings.Join(ids, ",") != "old-dead,old-left" {
		t.Fatalf("reaped %v", ids)
	}
	if got := len(tbl.Members()); got != 4 {
		t.Fatalf("%d members left, want 4", got)
	}

	ev, _ := tbl.Apply(Update{ID: "old-dead", State: Alive}, t0)
	if ev != EventJoin {
		t.Fatalf("a reaped node coming back gave %v, want join", ev)
	}
}

func TestLiveCountMatchesRecount(t *testing.T) {
	tbl := NewTable("self", "a", t0)
	rng := rand.New(rand.NewPCG(3, 3))
	for i := range 5000 {
		id := fmt.Sprintf("m%d", rng.IntN(30))
		tbl.Apply(Update{ID: id, State: State(rng.IntN(4)), Incarnation: uint64(rng.IntN(6))}, t0.Add(time.Duration(i)*time.Second))
		if rng.IntN(50) == 0 {
			tbl.Reap(t0.Add(time.Duration(i-20) * time.Second))
		}

		want := 0
		for _, m := range tbl.Members() {
			if m.State == Alive || m.State == Suspect {
				want++
			}
		}
		if got := tbl.Live(); got != want {
			t.Fatalf("after %d updates Live() = %d, recount = %d", i+1, got, want)
		}
	}
	tbl.Leave(t0)
	if tbl.Live() != len(tbl.Members())-1-countNotLive(tbl) {
		t.Fatalf("Live() wrong after leaving")
	}
}

func countNotLive(tbl *Table) int {
	n := 0
	for _, m := range tbl.Members() {
		if m.ID != "self" && m.State != Alive && m.State != Suspect {
			n++
		}
	}
	return n
}
