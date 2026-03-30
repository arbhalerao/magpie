package swim

import (
	"fmt"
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
