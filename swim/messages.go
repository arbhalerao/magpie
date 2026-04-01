package swim

type MsgType uint8

const (
	MsgPing MsgType = iota + 1
	MsgAck
	MsgPingReq
	MsgSyncReq
	MsgSync
)

func (t MsgType) String() string {
	switch t {
	case MsgPing:
		return "ping"
	case MsgAck:
		return "ack"
	case MsgPingReq:
		return "ping-req"
	case MsgSyncReq:
		return "sync-req"
	case MsgSync:
		return "sync"
	}
	return "unknown"
}

func (t MsgType) valid() bool {
	return t >= MsgPing && t <= MsgSync
}

type Message struct {
	Type       MsgType
	Seq        uint32
	From       string
	Target     string
	TargetAddr string
	Updates    []Update
}
