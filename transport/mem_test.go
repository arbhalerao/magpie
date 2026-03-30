package transport

import (
	"errors"
	"testing"
	"time"
)

func listen(t *testing.T, n *Network, addr string) *Mem {
	t.Helper()
	m, err := n.Listen(addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { m.Close() })
	return m
}

func recv(t *testing.T, m *Mem, within time.Duration) (Packet, bool) {
	t.Helper()
	select {
	case p := <-m.Packets():
		return p, true
	case <-time.After(within):
		return Packet{}, false
	}
}

func TestMemDelivers(t *testing.T) {
	n := NewNetwork(1)
	a, b := listen(t, n, "a"), listen(t, n, "b")

	buf := []byte("hello")
	if err := a.Send("b", buf); err != nil {
		t.Fatal(err)
	}
	buf[0] = 'J'

	p, ok := recv(t, b, time.Second)
	if !ok {
		t.Fatal("packet not delivered")
	}
	if p.From != "a" || string(p.Data) != "hello" {
		t.Fatalf("got %q from %q", p.Data, p.From)
	}
}

func TestMemUnknownAddrIsDropped(t *testing.T) {
	n := NewNetwork(1)
	a := listen(t, n, "a")
	if err := a.Send("nowhere", []byte("x")); err != nil {
		t.Fatalf("send to unknown addr: %v", err)
	}
}

func TestMemDuplicateListen(t *testing.T) {
	n := NewNetwork(1)
	listen(t, n, "a")
	if _, err := n.Listen("a"); !errors.Is(err, ErrAddrInUse) {
		t.Fatalf("err = %v", err)
	}
}

func TestMemLoss(t *testing.T) {
	n := NewNetwork(7)
	a, b := listen(t, n, "a"), listen(t, n, "b")
	n.SetLoss(0.3)

	const sent = 1000
	got := 0
	for range sent {
		a.Send("b", []byte("x"))
		select {
		case <-b.Packets():
			got++
		default:
		}
	}
	if rate := 1 - float64(got)/sent; rate < 0.25 || rate > 0.35 {
		t.Fatalf("loss rate = %.3f, want about 0.3", rate)
	}
}

func TestMemLossIsSeeded(t *testing.T) {
	pattern := func() string {
		n := NewNetwork(42)
		a, _ := n.Listen("a")
		b, _ := n.Listen("b")
		n.SetLoss(0.5)
		out := make([]byte, 64)
		for i := range out {
			a.Send("b", []byte("x"))
			select {
			case <-b.Packets():
				out[i] = '1'
			default:
				out[i] = '0'
			}
		}
		return string(out)
	}
	if first, second := pattern(), pattern(); first != second {
		t.Fatalf("same seed gave different drops:\n%s\n%s", first, second)
	}
}

func TestMemLatency(t *testing.T) {
	n := NewNetwork(1)
	a, b := listen(t, n, "a"), listen(t, n, "b")
	n.SetLatency(50*time.Millisecond, 60*time.Millisecond)

	start := time.Now()
	a.Send("b", []byte("x"))
	if _, ok := recv(t, b, time.Second); !ok {
		t.Fatal("packet not delivered")
	}
	if took := time.Since(start); took < 50*time.Millisecond {
		t.Fatalf("delivered after %v", took)
	}
}

func TestMemPartitionAndHeal(t *testing.T) {
	n := NewNetwork(1)
	a, b, c := listen(t, n, "a"), listen(t, n, "b"), listen(t, n, "c")
	n.Partition([]string{"a"}, []string{"b"})

	a.Send("b", []byte("x"))
	b.Send("a", []byte("x"))
	if _, ok := recv(t, b, 20*time.Millisecond); ok {
		t.Fatal("a reached b across the partition")
	}
	if _, ok := recv(t, a, 20*time.Millisecond); ok {
		t.Fatal("b reached a across the partition")
	}

	a.Send("c", []byte("x"))
	if _, ok := recv(t, c, time.Second); !ok {
		t.Fatal("a could not reach c")
	}

	n.Heal()
	a.Send("b", []byte("x"))
	if _, ok := recv(t, b, time.Second); !ok {
		t.Fatal("a could not reach b after heal")
	}
}

func TestMemClose(t *testing.T) {
	n := NewNetwork(1)
	a, b := listen(t, n, "a"), listen(t, n, "b")
	n.SetLatency(10*time.Millisecond, 10*time.Millisecond)

	a.Send("b", []byte("in flight"))
	b.Close()
	time.Sleep(30 * time.Millisecond)

	if _, ok := <-b.Packets(); ok {
		t.Fatal("closed transport received a packet")
	}
	if err := b.Send("a", []byte("x")); !errors.Is(err, ErrClosed) {
		t.Fatalf("send after close: %v", err)
	}
	if _, err := n.Listen("b"); err != nil {
		t.Fatalf("addr not freed after close: %v", err)
	}
}
