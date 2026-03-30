package swim

type MsgType uint8

const (
	MsgPing MsgType = iota + 1
	MsgAck
	MsgPingReq
)

func (t MsgType) String() string {
	switch t {
	case MsgPing:
		return "ping"
	case MsgAck:
		return "ack"
	case MsgPingReq:
		return "ping-req"
	}
	return "unknown"
}

func (t MsgType) valid() bool {
	return t >= MsgPing && t <= MsgPingReq
}

type Message struct {
	Type       MsgType
	Seq        uint32
	From       string
	Target     string
	TargetAddr string
	Updates    []Update
}
