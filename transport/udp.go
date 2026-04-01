package transport

import (
	"net"
	"sync"
	"sync/atomic"
)

const udpQueueSize = 1024

type UDP struct {
	conn      *net.UDPConn
	advertise string
	ch        chan Packet
	closed    atomic.Bool
	wg        sync.WaitGroup
}

func ListenUDP(bind, advertise string) (*UDP, error) {
	addr, err := net.ResolveUDPAddr("udp", bind)
	if err != nil {
		return nil, err
	}
	conn, err := net.ListenUDP("udp", addr)
	if err != nil {
		return nil, err
	}
	if advertise == "" {
		advertise = conn.LocalAddr().String()
	}
	u := &UDP{conn: conn, advertise: advertise, ch: make(chan Packet, udpQueueSize)}
	u.wg.Add(1)
	go u.readLoop()
	return u, nil
}

func (u *UDP) readLoop() {
	defer u.wg.Done()
	defer close(u.ch)
	buf := make([]byte, 65535)
	for {
		n, from, err := u.conn.ReadFromUDP(buf)
		if err != nil {
			if u.closed.Load() {
				return
			}
			continue
		}
		p := Packet{From: from.String(), Data: append([]byte(nil), buf[:n]...)}
		select {
		case u.ch <- p:
		default:
		}
	}
}

func (u *UDP) Send(addr string, b []byte) error {
	if u.closed.Load() {
		return ErrClosed
	}
	to, err := net.ResolveUDPAddr("udp", addr)
	if err != nil {
		return err
	}
	_, err = u.conn.WriteToUDP(b, to)
	return err
}

func (u *UDP) Packets() <-chan Packet {
	return u.ch
}

func (u *UDP) LocalAddr() string {
	return u.advertise
}

func (u *UDP) Close() error {
	if u.closed.Swap(true) {
		return nil
	}
	err := u.conn.Close()
	u.wg.Wait()
	return err
}
