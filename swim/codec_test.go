package swim

import (
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
)

func sampleUpdates(n int) []Update {
	us := make([]Update, n)
	for i := range us {
		us[i] = Update{
			ID:          fmt.Sprintf("node-%03d", i),
			Addr:        fmt.Sprintf("10.0.%d.%d:7946", i/250, i%250),
			State:       State(i % 4),
			Incarnation: uint64(i) * 1_000_003,
		}
	}
	return us
}

func TestCodecRoundTrip(t *testing.T) {
	cases := []Message{
		{Type: MsgPing, Seq: 1, From: "n1"},
		{Type: MsgAck, Seq: 42, From: "n2", Updates: sampleUpdates(3)},
		{Type: MsgPingReq, Seq: 1<<32 - 1, From: "n1", Target: "n7", TargetAddr: "10.0.0.7:7946", Updates: sampleUpdates(1)},
	}
	for _, m := range cases {
		t.Run(m.Type.String(), func(t *testing.T) {
			b, n, err := Encode(m, MaxPacketSize)
			if err != nil {
				t.Fatal(err)
			}
			if n != len(m.Updates) {
				t.Fatalf("packed %d of %d updates", n, len(m.Updates))
			}
			got, err := Decode(b)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got, m) {
				t.Fatalf("got %+v\nwant %+v", got, m)
			}
		})
	}
}

func TestEncodeFitsPacketSize(t *testing.T) {
	m := Message{Type: MsgPing, Seq: 7, From: "n1", Updates: sampleUpdates(200)}

	b, n, err := Encode(m, MaxPacketSize)
	if err != nil {
		t.Fatal(err)
	}
	if len(b) > MaxPacketSize {
		t.Fatalf("packet is %d bytes", len(b))
	}
	if n == 0 || n == len(m.Updates) {
		t.Fatalf("packed %d updates, expected a partial fit", n)
	}

	got, err := Decode(b)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got.Updates, m.Updates[:n]) {
		t.Fatalf("decoded updates are not the first %d sent", n)
	}
}

func TestEncodeErrors(t *testing.T) {
	long := strings.Repeat("x", 256)
	cases := []struct {
		name string
		m    Message
		max  int
		want error
	}{
		{"bad type", Message{Type: 0}, MaxPacketSize, ErrMsgType},
		{"long from", Message{Type: MsgPing, From: long}, MaxPacketSize, ErrStringLen},
		{"long update id", Message{Type: MsgPing, Updates: []Update{{ID: long}}}, MaxPacketSize, ErrStringLen},
		{"bad state", Message{Type: MsgPing, Updates: []Update{{ID: "n1", State: Left + 1}}}, MaxPacketSize, ErrState},
		{"header too big", Message{Type: MsgPing, From: "n1"}, 8, ErrTooLarge},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, _, err := Encode(tc.m, tc.max); !errors.Is(err, tc.want) {
				t.Fatalf("err = %v, want %v", err, tc.want)
			}
		})
	}
}

func TestDecodeErrors(t *testing.T) {
	valid, _, err := Encode(Message{Type: MsgAck, Seq: 3, From: "n1", Updates: sampleUpdates(2)}, MaxPacketSize)
	if err != nil {
		t.Fatal(err)
	}

	withByte := func(i int, v byte) []byte {
		b := append([]byte(nil), valid...)
		b[i] = v
		return b
	}
	stateAt := len(valid) - 9

	cases := []struct {
		name string
		b    []byte
		want error
	}{
		{"empty", nil, ErrShortPacket},
		{"bad version", withByte(0, 9), ErrVersion},
		{"bad type", withByte(1, 0), ErrMsgType},
		{"bad state", withByte(stateAt, byte(Left+1)), ErrState},
		{"trailing byte", append(append([]byte(nil), valid...), 0), ErrTrailing},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := Decode(tc.b); !errors.Is(err, tc.want) {
				t.Fatalf("err = %v, want %v", err, tc.want)
			}
		})
	}

	for i := range valid {
		if _, err := Decode(valid[:i]); !errors.Is(err, ErrShortPacket) {
			t.Fatalf("prefix of %d bytes: err = %v", i, err)
		}
	}
}

func FuzzDecode(f *testing.F) {
	for _, m := range []Message{
		{Type: MsgPing, Seq: 1, From: "n1"},
		{Type: MsgAck, Seq: 2, From: "n2", Updates: sampleUpdates(4)},
		{Type: MsgPingReq, Seq: 3, From: "n1", Target: "n3", TargetAddr: "10.0.0.3:7946"},
	} {
		b, _, err := Encode(m, MaxPacketSize)
		if err != nil {
			f.Fatal(err)
		}
		f.Add(b)
	}

	f.Fuzz(func(t *testing.T, b []byte) {
		m, err := Decode(b)
		if err != nil {
			return
		}
		again, n, err := Encode(m, len(b))
		if err != nil {
			t.Fatalf("decoded message does not re-encode: %v", err)
		}
		if n != len(m.Updates) || string(again) != string(b) {
			t.Fatalf("re-encoding changed the packet")
		}
	})
}
