package transport

import (
	"testing"
	"time"
)

func faultyPair(t *testing.T) (*Faulty, *Mem) {
	t.Helper()
	n := NewNetwork(1)
	a, b := listen(t, n, "a"), listen(t, n, "b")
	return NewFaulty(a), b
}

func TestFaultyPassesTrafficByDefault(t *testing.T) {
	f, b := faultyPair(t)

	f.Send("b", []byte("out"))
	if _, ok := recv(t, b, time.Second); !ok {
		t.Fatal("outgoing packet dropped")
	}
	b.Send("a", []byte("in"))
	select {
	case p := <-f.Packets():
		if string(p.Data) != "in" {
			t.Fatalf("got %q", p.Data)
		}
	case <-time.After(time.Second):
		t.Fatal("incoming packet dropped")
	}
}

func TestFaultyIsolateDropsBothWaysThenRecovers(t *testing.T) {
	f, b := faultyPair(t)
	f.Isolate(50 * time.Millisecond)

	f.Send("b", []byte("x"))
	b.Send("a", []byte("x"))
	if _, ok := recv(t, b, 20*time.Millisecond); ok {
		t.Fatal("isolated node sent a packet")
	}
	select {
	case <-f.Packets():
		t.Fatal("isolated node received a packet")
	case <-time.After(20 * time.Millisecond):
	}

	time.Sleep(50 * time.Millisecond)
	f.Send("b", []byte("x"))
	if _, ok := recv(t, b, time.Second); !ok {
		t.Fatal("still isolated after the window")
	}
}

func TestFaultyLoss(t *testing.T) {
	f, b := faultyPair(t)
	f.SetLoss(1)
	for range 50 {
		f.Send("b", []byte("x"))
	}
	if _, ok := recv(t, b, 20*time.Millisecond); ok {
		t.Fatal("packet got through at 100% loss")
	}

	f.SetLoss(0)
	f.Send("b", []byte("x"))
	if _, ok := recv(t, b, time.Second); !ok {
		t.Fatal("packet dropped at 0% loss")
	}
	if loss, _ := f.Faults(); loss != 0 {
		t.Fatalf("loss = %v", loss)
	}
}

func TestFaultyCloseClosesPackets(t *testing.T) {
	f, _ := faultyPair(t)
	f.Close()
	select {
	case _, ok := <-f.Packets():
		if ok {
			t.Fatal("received after close")
		}
	case <-time.After(time.Second):
		t.Fatal("packets channel not closed")
	}
}
