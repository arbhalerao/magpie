package transport

import (
	"math/rand/v2"
	"sync"
	"time"
)

type Faulty struct {
	inner Transport
	out   chan Packet

	mu       sync.Mutex
	rng      *rand.Rand
	loss     float64
	isolated time.Time
}

func NewFaulty(inner Transport) *Faulty {
	f := &Faulty{
		inner: inner,
		out:   make(chan Packet, udpQueueSize),
		rng:   rand.New(rand.NewPCG(rand.Uint64(), rand.Uint64())),
	}
	go f.forward()
	return f
}

func (f *Faulty) forward() {
	defer close(f.out)
	for p := range f.inner.Packets() {
		if f.drop() {
			continue
		}
		select {
		case f.out <- p:
		default:
		}
	}
}

func (f *Faulty) drop() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if time.Now().Before(f.isolated) {
		return true
	}
	return f.loss > 0 && f.rng.Float64() < f.loss
}

func (f *Faulty) SetLoss(p float64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.loss = p
}

func (f *Faulty) Isolate(d time.Duration) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.isolated = time.Now().Add(d)
}

func (f *Faulty) Faults() (loss float64, isolatedUntil time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.loss, f.isolated
}

func (f *Faulty) Send(addr string, b []byte) error {
	if f.drop() {
		return nil
	}
	return f.inner.Send(addr, b)
}

func (f *Faulty) Packets() <-chan Packet {
	return f.out
}

func (f *Faulty) LocalAddr() string {
	return f.inner.LocalAddr()
}

func (f *Faulty) Close() error {
	return f.inner.Close()
}
