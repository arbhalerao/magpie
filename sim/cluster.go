package sim

import (
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/arbhalerao/magpie/swim"
	"github.com/arbhalerao/magpie/transport"
)

type Counter struct {
	Probe atomic.Int64
	Sync  atomic.Int64
	Bytes atomic.Int64
}

func (c *Counter) Reset() {
	c.Probe.Store(0)
	c.Sync.Store(0)
	c.Bytes.Store(0)
}

type counted struct {
	transport.Transport
	c *Counter
}

func (t counted) Send(addr string, b []byte) error {
	if len(b) > 1 && (swim.MsgType(b[1]) == swim.MsgSyncReq || swim.MsgType(b[1]) == swim.MsgSync) {
		t.c.Sync.Add(1)
	} else {
		t.c.Probe.Add(1)
	}
	t.c.Bytes.Add(int64(len(b)))
	return t.Transport.Send(addr, b)
}

type Cluster struct {
	Net   *transport.Network
	Nodes []*swim.Node
	Count *Counter

	mu      sync.Mutex
	onEvent func(observer int, e swim.MemberEvent, at time.Time)
	done    chan struct{}
}

func ID(i int) string {
	return fmt.Sprintf("n%d", i)
}

func StartSWIM(size int, seed uint64, cfg func(id string) swim.Config) (*Cluster, error) {
	c := &Cluster{Net: transport.NewNetwork(seed), Count: &Counter{}, done: make(chan struct{})}
	for i := range size {
		mem, err := c.Net.Listen(ID(i))
		if err != nil {
			c.Stop()
			return nil, err
		}
		node := swim.New(cfg(ID(i)), counted{mem, c.Count})
		node.Start()
		c.Nodes = append(c.Nodes, node)
		go c.watch(i, node)
		if i > 0 {
			if err := node.Join([]string{ID(0)}, 5*time.Second); err != nil {
				c.Stop()
				return nil, fmt.Errorf("%s could not join: %w", ID(i), err)
			}
		}
	}
	if err := c.settle(size, 2*time.Minute); err != nil {
		c.Stop()
		return nil, err
	}
	return c, nil
}

func (c *Cluster) watch(i int, node *swim.Node) {
	for {
		select {
		case <-c.done:
			return
		case e := <-node.Events():
			c.mu.Lock()
			f := c.onEvent
			c.mu.Unlock()
			if f != nil {
				f(i, e, time.Now())
			}
		}
	}
}

func (c *Cluster) OnEvent(f func(observer int, e swim.MemberEvent, at time.Time)) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.onEvent = f
}

func (c *Cluster) settle(size int, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if c.agreed(size) {
			return nil
		}
		time.Sleep(500 * time.Millisecond)
	}
	return fmt.Errorf("%d nodes never agreed on membership", size)
}

func (c *Cluster) agreed(size int) bool {
	for _, n := range c.Nodes {
		ms := n.Members()
		if len(ms) != size {
			return false
		}
		for _, m := range ms {
			if m.State != swim.Alive {
				return false
			}
		}
	}
	return true
}

func (c *Cluster) Stop() {
	select {
	case <-c.done:
	default:
		close(c.done)
	}
	for _, n := range c.Nodes {
		n.Stop()
	}
}
