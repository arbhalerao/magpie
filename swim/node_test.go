package swim

import (
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/arbhalerao/magpie/transport"
)

func testConfig(id string) Config {
	return Config{
		ID:             id,
		ProbeInterval:  30 * time.Millisecond,
		ProbeTimeout:   10 * time.Millisecond,
		IndirectChecks: 3,
		SuspicionMult:  2,
		RetransmitMult: 4,
		SyncInterval:   200 * time.Millisecond,
	}
}

func newCluster(t *testing.T, net *transport.Network, size int, cfg func(string) Config) []*Node {
	t.Helper()
	nodes := make([]*Node, size)
	for i := range nodes {
		id := fmt.Sprintf("n%d", i)
		tr, err := net.Listen(id)
		if err != nil {
			t.Fatal(err)
		}
		nodes[i] = New(cfg(id), tr)
	}
	for _, a := range nodes {
		for _, b := range nodes {
			if a != b {
				a.table.Apply(Update{ID: b.cfg.ID, Addr: b.tr.LocalAddr(), State: Alive}, time.Now())
			}
		}
	}
	for _, nd := range nodes {
		nd.Start()
		t.Cleanup(nd.Stop)
	}
	return nodes
}

func stateOf(n *Node, id string) State {
	m, ok := n.table.Get(id)
	if !ok {
		return State(255)
	}
	return m.State
}

func eventually(t *testing.T, within time.Duration, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(within)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal(msg)
}

func drain(n *Node) []MemberEvent {
	var out []MemberEvent
	for {
		select {
		case e := <-n.Events():
			out = append(out, e)
		default:
			return out
		}
	}
}

func TestHealthyPairStaysAlive(t *testing.T) {
	nodes := newCluster(t, transport.NewNetwork(1), 2, testConfig)
	time.Sleep(300 * time.Millisecond)
	for _, nd := range nodes {
		if evs := drain(nd); len(evs) != 0 {
			t.Fatalf("%s saw events in a healthy cluster: %+v", nd.cfg.ID, evs)
		}
	}
}

func TestStoppedPeerIsSuspected(t *testing.T) {
	nodes := newCluster(t, transport.NewNetwork(1), 2, testConfig)
	nodes[1].Stop()
	eventually(t, time.Second, func() bool { return stateOf(nodes[0], "n1") == Suspect },
		"n0 never suspected n1")
}

func TestIndirectProbeSurvivesBrokenLink(t *testing.T) {
	net := transport.NewNetwork(1)
	nodes := newCluster(t, net, 5, testConfig)
	net.Partition([]string{"n0"}, []string{"n1"})

	time.Sleep(600 * time.Millisecond)
	for _, nd := range nodes {
		for _, e := range drain(nd) {
			t.Fatalf("%s: %v %s", nd.cfg.ID, e.Event, e.Member.ID)
		}
	}
}

func TestBrokenLinkWithoutIndirectProbes(t *testing.T) {
	net := transport.NewNetwork(1)
	nodes := newCluster(t, net, 5, func(id string) Config {
		c := testConfig(id)
		c.IndirectChecks = 0
		return c
	})
	net.Partition([]string{"n0"}, []string{"n1"})

	eventually(t, time.Second, func() bool { return stateOf(nodes[0], "n1") == Suspect },
		"n0 never suspected n1 without indirect probes")
}

func TestCrashedNodeDeclaredDeadEverywhere(t *testing.T) {
	nodes := newCluster(t, transport.NewNetwork(1), 10, testConfig)
	nodes[9].Stop()

	eventually(t, 5*time.Second, func() bool {
		for _, nd := range nodes[:9] {
			if stateOf(nd, "n9") != Dead {
				return false
			}
		}
		return true
	}, "not every node declared n9 dead")

	for _, nd := range nodes[:9] {
		for id := range 9 {
			if s := stateOf(nd, fmt.Sprintf("n%d", id)); s != Alive {
				t.Fatalf("%s sees n%d as %v", nd.cfg.ID, id, s)
			}
		}
	}
}

func TestSuspicionCancelledByNewerAlive(t *testing.T) {
	net := transport.NewNetwork(1)
	tr, _ := net.Listen("n0")
	nd := New(testConfig("n0"), tr)
	defer nd.Stop()

	nd.apply(Update{ID: "n1", Addr: "n1", State: Alive, Incarnation: 1})
	nd.apply(Update{ID: "n1", Addr: "n1", State: Suspect, Incarnation: 1})
	nd.apply(Update{ID: "n1", Addr: "n1", State: Alive, Incarnation: 2})

	time.Sleep(4 * nd.suspicionTimeout())
	if s := stateOf(nd, "n1"); s != Alive {
		t.Fatalf("n1 is %v after refuting", s)
	}
}

func TestSuspicionTimesOut(t *testing.T) {
	net := transport.NewNetwork(1)
	tr, _ := net.Listen("n0")
	nd := New(testConfig("n0"), tr)
	defer nd.Stop()

	nd.apply(Update{ID: "n1", Addr: "n1", State: Alive, Incarnation: 1})
	nd.apply(Update{ID: "n1", Addr: "n1", State: Suspect, Incarnation: 1})

	eventually(t, time.Second, func() bool { return stateOf(nd, "n1") == Dead },
		"suspect was never declared dead")
}

func TestSuspicionTimeoutGrowsWithCluster(t *testing.T) {
	net := transport.NewNetwork(1)
	tr, _ := net.Listen("self")
	nd := New(testConfig("self"), tr)

	small := nd.suspicionTimeout()
	for i := range 99 {
		nd.table.Apply(Update{ID: fmt.Sprintf("p%d", i), State: Alive}, time.Now())
	}
	if big := nd.suspicionTimeout(); big != 2*small {
		t.Fatalf("timeout for 100 members = %v, want %v", big, 2*small)
	}
}

func TestProbeOrderVisitsEveryMemberOncePerRound(t *testing.T) {
	net := transport.NewNetwork(1)
	tr, _ := net.Listen("self")
	nd := New(testConfig("self"), tr)
	for i := range 5 {
		nd.apply(Update{ID: fmt.Sprintf("p%d", i), State: Alive})
	}
	nd.apply(Update{ID: "gone", State: Alive})
	nd.apply(Update{ID: "gone", State: Dead})

	for round := range 3 {
		seen := map[string]bool{}
		for range 5 {
			m, ok := nd.nextTarget()
			if !ok {
				t.Fatal("no target")
			}
			if m.ID == "gone" || m.ID == "self" {
				t.Fatalf("probed %s", m.ID)
			}
			if seen[m.ID] {
				t.Fatalf("round %d probed %s twice", round, m.ID)
			}
			seen[m.ID] = true
		}
	}
}

func TestNewMemberProbedInCurrentRound(t *testing.T) {
	net := transport.NewNetwork(1)
	tr, _ := net.Listen("self")
	nd := New(testConfig("self"), tr)
	for i := range 4 {
		nd.apply(Update{ID: fmt.Sprintf("p%d", i), State: Alive})
	}
	for range 4 {
		nd.nextTarget()
	}
	nd.nextTarget()

	nd.apply(Update{ID: "late", State: Alive})
	for range 4 {
		if m, _ := nd.nextTarget(); m.ID == "late" {
			return
		}
	}
	t.Fatal("new member was not probed in the round it joined")
}

func TestNoTargetsWhenAlone(t *testing.T) {
	net := transport.NewNetwork(1)
	tr, _ := net.Listen("self")
	nd := New(testConfig("self"), tr)
	if m, ok := nd.nextTarget(); ok {
		t.Fatalf("got target %s with no peers", m.ID)
	}
}

func TestSuspectedNodeRefutes(t *testing.T) {
	nodes := newCluster(t, transport.NewNetwork(1), 3, func(id string) Config {
		c := testConfig(id)
		c.SuspicionMult = 10
		return c
	})
	nodes[0].apply(Update{ID: "n1", Addr: "n1", State: Suspect, Incarnation: 0})

	eventually(t, time.Second, func() bool {
		m, _ := nodes[0].table.Get("n1")
		return m.State == Alive && m.Incarnation >= 1
	}, "n1 never refuted the suspicion")
}

func TestPacketLossDoesNotKillHealthyNodes(t *testing.T) {
	net := transport.NewNetwork(3)
	nodes := newCluster(t, net, 10, func(id string) Config {
		c := testConfig(id)
		c.SuspicionMult = 5
		return c
	})
	net.SetLoss(0.1)
	time.Sleep(2 * time.Second)
	net.SetLoss(0)

	eventually(t, 2*time.Second, func() bool {
		for _, nd := range nodes {
			for _, m := range nd.Members() {
				if m.State != Alive {
					return false
				}
			}
		}
		return true
	}, "cluster did not settle back to all alive after loss stopped")
}

func TestFailureReachesNodeThatNeverProbes(t *testing.T) {
	nodes := newCluster(t, transport.NewNetwork(1), 10, func(id string) Config {
		c := testConfig(id)
		if id == "n0" {
			c.ProbeInterval = time.Hour
		}
		return c
	})
	nodes[9].Stop()

	eventually(t, 5*time.Second, func() bool { return stateOf(nodes[0], "n9") != Alive },
		"n0 never heard that n9 failed")
}

func startNode(t *testing.T, net *transport.Network, id string, cfg func(string) Config) *Node {
	t.Helper()
	tr, err := net.Listen(id)
	if err != nil {
		t.Fatal(err)
	}
	nd := New(cfg(id), tr)
	nd.Start()
	t.Cleanup(nd.Stop)
	return nd
}

func allAgree(nodes []*Node, want map[string]State) bool {
	for _, nd := range nodes {
		for id, s := range want {
			if stateOf(nd, id) != s {
				return false
			}
		}
	}
	return true
}

func TestJoinThroughSeed(t *testing.T) {
	net := transport.NewNetwork(1)
	nodes := []*Node{startNode(t, net, "n0", testConfig)}
	for i := 1; i < 5; i++ {
		nd := startNode(t, net, fmt.Sprintf("n%d", i), testConfig)
		if err := nd.Join([]string{"n0"}, time.Second); err != nil {
			t.Fatal(err)
		}
		nodes = append(nodes, nd)
	}

	want := map[string]State{"n0": Alive, "n1": Alive, "n2": Alive, "n3": Alive, "n4": Alive}
	eventually(t, 3*time.Second, func() bool { return allAgree(nodes, want) },
		"nodes never agreed on membership after joining")
}

func TestJoinTimesOutWithoutSeed(t *testing.T) {
	nd := startNode(t, transport.NewNetwork(1), "n0", testConfig)
	if err := nd.Join([]string{"nobody"}, 100*time.Millisecond); !errors.Is(err, ErrJoinTimeout) {
		t.Fatalf("err = %v", err)
	}
}

func TestRejoinAfterCrash(t *testing.T) {
	net := transport.NewNetwork(1)
	nodes := newCluster(t, net, 5, testConfig)
	nodes[4].Stop()
	eventually(t, 5*time.Second, func() bool { return allAgree(nodes[:4], map[string]State{"n4": Dead}) },
		"n4 was never declared dead")

	back := startNode(t, net, "n4", testConfig)
	if err := back.Join([]string{"n0"}, time.Second); err != nil {
		t.Fatal(err)
	}
	eventually(t, 3*time.Second, func() bool { return allAgree(nodes[:4], map[string]State{"n4": Alive}) },
		"n4 never came back after rejoining")
	if back.table.Self().Incarnation == 0 {
		t.Fatal("rejoined node did not bump its incarnation past the dead record")
	}
}

func TestLeaveSpreads(t *testing.T) {
	nodes := newCluster(t, transport.NewNetwork(1), 5, testConfig)
	nodes[4].Leave(time.Second)

	eventually(t, 2*time.Second, func() bool { return allAgree(nodes[:4], map[string]State{"n4": Left}) },
		"not every node saw n4 leave")
	for _, nd := range nodes[:4] {
		for _, e := range drain(nd) {
			if e.Member.ID == "n4" && (e.Event == EventSuspect || e.Event == EventDead) {
				t.Fatalf("%s treated the leaving node as failed: %v", nd.cfg.ID, e.Event)
			}
		}
	}
}

func TestTwoHundredNodes(t *testing.T) {
	if testing.Short() || raceEnabled {
		t.Skip("200 nodes overload the race detector and fail on timing, not logic")
	}
	cfg := func(id string) Config {
		return Config{
			ID:             id,
			ProbeInterval:  50 * time.Millisecond,
			ProbeTimeout:   20 * time.Millisecond,
			IndirectChecks: 3,
			SuspicionMult:  4,
			RetransmitMult: 4,
			SyncInterval:   500 * time.Millisecond,
		}
	}

	const size = 200
	net := transport.NewNetwork(1)
	nodes := []*Node{startNode(t, net, "n0", cfg)}
	for i := 1; i < size; i++ {
		nd := startNode(t, net, fmt.Sprintf("n%d", i), cfg)
		if err := nd.Join([]string{"n0"}, 2*time.Second); err != nil {
			t.Fatal(err)
		}
		nodes = append(nodes, nd)
	}

	want := map[string]State{}
	for i := range size {
		want[fmt.Sprintf("n%d", i)] = Alive
	}
	eventually(t, 20*time.Second, func() bool { return allAgree(nodes, want) },
		"200 nodes never agreed everyone was alive: "+disagreement(nodes, want))

	for _, nd := range nodes[195:] {
		nd.Stop()
		want[nd.cfg.ID] = Dead
	}
	var wg sync.WaitGroup
	for _, nd := range nodes[190:195] {
		wg.Add(1)
		go func() {
			defer wg.Done()
			nd.Leave(time.Second)
		}()
		want[nd.cfg.ID] = Left
	}
	wg.Wait()

	eventually(t, 20*time.Second, func() bool { return allAgree(nodes[:190], want) },
		"survivors never agreed on who crashed and who left: "+disagreement(nodes[:190], want))
}

func disagreement(nodes []*Node, want map[string]State) string {
	counts := map[string]int{}
	for _, nd := range nodes {
		for id, s := range want {
			if got := stateOf(nd, id); got != s {
				counts[fmt.Sprintf("%v instead of %v", got, s)]++
			}
		}
	}
	return fmt.Sprint(counts)
}

func TestClusterOverUDP(t *testing.T) {
	var nodes []*Node
	for i := range 3 {
		tr, err := transport.ListenUDP("127.0.0.1:0", "")
		if err != nil {
			t.Fatal(err)
		}
		nd := New(testConfig(fmt.Sprintf("n%d", i)), tr)
		nd.Start()
		t.Cleanup(nd.Stop)
		if i > 0 {
			if err := nd.Join([]string{nodes[0].tr.LocalAddr()}, time.Second); err != nil {
				t.Fatal(err)
			}
		}
		nodes = append(nodes, nd)
	}

	eventually(t, 3*time.Second, func() bool {
		return allAgree(nodes, map[string]State{"n0": Alive, "n1": Alive, "n2": Alive})
	}, "udp cluster never formed")

	nodes[2].Stop()
	eventually(t, 3*time.Second, func() bool { return allAgree(nodes[:2], map[string]State{"n2": Dead}) },
		"udp cluster never noticed n2 crash")
}

func TestJoinIgnoresOwnReply(t *testing.T) {
	nd := startNode(t, transport.NewNetwork(1), "n0", testConfig)
	if err := nd.Join([]string{"n0"}, 100*time.Millisecond); !errors.Is(err, ErrJoinTimeout) {
		t.Fatalf("joining only ourselves returned %v", err)
	}
}

func TestHealsAfterPartition(t *testing.T) {
	net := transport.NewNetwork(1)
	nodes := newCluster(t, net, 5, testConfig)
	net.Partition([]string{"n0"}, []string{"n1", "n2", "n3", "n4"})

	eventually(t, 5*time.Second, func() bool {
		return stateOf(nodes[0], "n1") == Dead && allAgree(nodes[1:], map[string]State{"n0": Dead})
	}, "the two sides never declared each other dead")

	net.Heal()
	want := map[string]State{"n0": Alive, "n1": Alive, "n2": Alive, "n3": Alive, "n4": Alive}
	eventually(t, 5*time.Second, func() bool { return allAgree(nodes, want) },
		"cluster did not heal after the partition: "+disagreement(nodes, want))
}

func TestRejoinAfterLeave(t *testing.T) {
	net := transport.NewNetwork(1)
	nodes := newCluster(t, net, 4, testConfig)
	nodes[3].table.Apply(Update{ID: "n3", State: Suspect, Incarnation: 0}, time.Now())
	nodes[3].table.Apply(Update{ID: "n3", State: Suspect, Incarnation: 2}, time.Now())
	nodes[3].Leave(time.Second)
	eventually(t, 3*time.Second, func() bool { return allAgree(nodes[:3], map[string]State{"n3": Left}) },
		"n3 never left")

	back := startNode(t, net, "n3", testConfig)
	if err := back.Join([]string{"n0"}, time.Second); err != nil {
		t.Fatal(err)
	}
	eventually(t, 3*time.Second, func() bool { return allAgree(nodes[:3], map[string]State{"n3": Alive}) },
		"n3 is still shown as left after starting again")
}

func TestDeadMembersAreRemoved(t *testing.T) {
	nodes := newCluster(t, transport.NewNetwork(1), 4, func(id string) Config {
		c := testConfig(id)
		c.ReapAfter = 300 * time.Millisecond
		return c
	})
	nodes[3].Stop()

	eventually(t, 5*time.Second, func() bool {
		for _, nd := range nodes[:3] {
			if _, ok := nd.table.Get("n3"); ok {
				return false
			}
		}
		return true
	}, "n3 was never removed")

	removed := false
	for _, e := range drain(nodes[0]) {
		if e.Event == EventRemove && e.Member.ID == "n3" {
			removed = true
		}
	}
	if !removed {
		t.Fatal("no remove event for n3")
	}
}
