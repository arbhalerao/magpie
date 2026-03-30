package transport

import "errors"

var (
	ErrClosed    = errors.New("transport: closed")
	ErrAddrInUse = errors.New("transport: address in use")
)

type Packet struct {
	From string
	Data []byte
}

type Transport interface {
	Send(addr string, b []byte) error
	Packets() <-chan Packet
	LocalAddr() string
	Close() error
}
