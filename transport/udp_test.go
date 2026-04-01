package transport

import (
	"errors"
	"testing"
	"time"
)

func listenUDP(t *testing.T) *UDP {
	t.Helper()
	u, err := ListenUDP("127.0.0.1:0", "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { u.Close() })
	return u
}

func TestUDPRoundTrip(t *testing.T) {
	a, b := listenUDP(t), listenUDP(t)

	if err := a.Send(b.LocalAddr(), []byte("ping")); err != nil {
		t.Fatal(err)
	}
	var p Packet
	select {
	case p = <-b.Packets():
	case <-time.After(time.Second):
		t.Fatal("no packet")
	}
	if string(p.Data) != "ping" || p.From != a.LocalAddr() {
		t.Fatalf("got %q from %s", p.Data, p.From)
	}

	if err := b.Send(p.From, []byte("ack")); err != nil {
		t.Fatal(err)
	}
	select {
	case p = <-a.Packets():
		if string(p.Data) != "ack" {
			t.Fatalf("got %q", p.Data)
		}
	case <-time.After(time.Second):
		t.Fatal("no reply")
	}
}

func TestUDPAdvertise(t *testing.T) {
	u, err := ListenUDP("127.0.0.1:0", "10.1.2.3:7946")
	if err != nil {
		t.Fatal(err)
	}
	defer u.Close()
	if u.LocalAddr() != "10.1.2.3:7946" {
		t.Fatalf("LocalAddr = %s", u.LocalAddr())
	}
}

func TestUDPClose(t *testing.T) {
	u, err := ListenUDP("127.0.0.1:0", "")
	if err != nil {
		t.Fatal(err)
	}
	u.Close()
	if _, ok := <-u.Packets(); ok {
		t.Fatal("packets channel still open after close")
	}
	if err := u.Send("127.0.0.1:1", []byte("x")); !errors.Is(err, ErrClosed) {
		t.Fatalf("send after close: %v", err)
	}
	if err := u.Close(); err != nil {
		t.Fatalf("second close: %v", err)
	}
}
