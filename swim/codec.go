package swim

import (
	"encoding/binary"
	"errors"
	"math"
)

const (
	codecVersion  = 1
	MaxPacketSize = 1400
	minUpdateSize = 1 + 1 + 1 + 8
)

var (
	ErrShortPacket = errors.New("swim: short packet")
	ErrVersion     = errors.New("swim: unsupported codec version")
	ErrMsgType     = errors.New("swim: unknown message type")
	ErrState       = errors.New("swim: unknown member state")
	ErrTrailing    = errors.New("swim: trailing bytes after message")
	ErrTooLarge    = errors.New("swim: message header does not fit")
	ErrStringLen   = errors.New("swim: string longer than 255 bytes")
)

func Encode(m Message, max int) ([]byte, int, error) {
	if !m.Type.valid() {
		return nil, 0, ErrMsgType
	}

	b := make([]byte, 0, max)
	b = append(b, codecVersion, byte(m.Type))
	b = binary.BigEndian.AppendUint32(b, m.Seq)
	var err error
	for _, s := range []string{m.From, m.Target, m.TargetAddr} {
		if b, err = appendString(b, s); err != nil {
			return nil, 0, err
		}
	}

	countAt := len(b)
	b = append(b, 0, 0)
	if len(b) > max {
		return nil, 0, ErrTooLarge
	}

	n := 0
	for _, u := range m.Updates {
		if n == math.MaxUint16 {
			break
		}
		next, err := appendUpdate(b, u)
		if err != nil {
			return nil, 0, err
		}
		if len(next) > max {
			break
		}
		b = next
		n++
	}
	binary.BigEndian.PutUint16(b[countAt:], uint16(n))
	return b, n, nil
}

func appendString(b []byte, s string) ([]byte, error) {
	if len(s) > math.MaxUint8 {
		return nil, ErrStringLen
	}
	b = append(b, byte(len(s)))
	return append(b, s...), nil
}

func appendUpdate(b []byte, u Update) ([]byte, error) {
	if u.State > Left {
		return nil, ErrState
	}
	b, err := appendString(b, u.ID)
	if err != nil {
		return nil, err
	}
	if b, err = appendString(b, u.Addr); err != nil {
		return nil, err
	}
	b = append(b, byte(u.State))
	return binary.BigEndian.AppendUint64(b, u.Incarnation), nil
}

func Decode(b []byte) (Message, error) {
	r := reader{b: b}

	if v := r.u8(); r.err == nil && v != codecVersion {
		return Message{}, ErrVersion
	}

	var m Message
	m.Type = MsgType(r.u8())
	m.Seq = r.u32()
	m.From = r.str()
	m.Target = r.str()
	m.TargetAddr = r.str()
	n := int(r.u16())
	if r.err != nil {
		return Message{}, r.err
	}
	if !m.Type.valid() {
		return Message{}, ErrMsgType
	}

	if n > 0 {
		m.Updates = make([]Update, 0, min(n, len(r.b)/minUpdateSize))
	}
	for range n {
		var u Update
		u.ID = r.str()
		u.Addr = r.str()
		u.State = State(r.u8())
		u.Incarnation = r.u64()
		if r.err != nil {
			return Message{}, r.err
		}
		if u.State > Left {
			return Message{}, ErrState
		}
		m.Updates = append(m.Updates, u)
	}

	if len(r.b) != 0 {
		return Message{}, ErrTrailing
	}
	return m, nil
}

type reader struct {
	b   []byte
	err error
}

func (r *reader) take(n int) []byte {
	if r.err != nil {
		return nil
	}
	if len(r.b) < n {
		r.err = ErrShortPacket
		return nil
	}
	out := r.b[:n]
	r.b = r.b[n:]
	return out
}

func (r *reader) u8() uint8 {
	if b := r.take(1); b != nil {
		return b[0]
	}
	return 0
}

func (r *reader) u16() uint16 {
	if b := r.take(2); b != nil {
		return binary.BigEndian.Uint16(b)
	}
	return 0
}

func (r *reader) u32() uint32 {
	if b := r.take(4); b != nil {
		return binary.BigEndian.Uint32(b)
	}
	return 0
}

func (r *reader) u64() uint64 {
	if b := r.take(8); b != nil {
		return binary.BigEndian.Uint64(b)
	}
	return 0
}

func (r *reader) str() string {
	n := int(r.u8())
	if b := r.take(n); b != nil {
		return string(b)
	}
	return ""
}
