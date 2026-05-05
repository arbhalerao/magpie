package sim

import (
	"fmt"
	"sync"
	"time"

	"github.com/arbhalerao/magpie/swim"
)

const (
	VariantSuspicion   = "swim"
	VariantNoSuspicion = "swim-no-suspicion"
	VariantHeartbeat   = "heartbeat"
)

type Params struct {
	Period         time.Duration
	Timeout        time.Duration
	IndirectChecks int
	SuspicionMult  int
	RetransmitMult int
	SyncInterval   time.Duration
	MissedBeats    int
}

func DefaultParams() Params {
	return Params{
		Period:         200 * time.Millisecond,
		Timeout:        80 * time.Millisecond,
		IndirectChecks: 3,
		SuspicionMult:  4,
		RetransmitMult: 4,
		SyncInterval:   10 * time.Second,
		MissedBeats:    3,
	}
}

func (p Params) config(suspicionMult int) func(string) swim.Config {
	return func(id string) swim.Config {
		return swim.Config{
			ID:             id,
			ProbeInterval:  p.Period,
			ProbeTimeout:   p.Timeout,
			IndirectChecks: p.IndirectChecks,
			SuspicionMult:  suspicionMult,
			RetransmitMult: p.RetransmitMult,
			SyncInterval:   p.SyncInterval,
		}
	}
}

type FalsePositiveResult struct {
	Variant       string
	Nodes         int
	Loss          float64
	Seed          uint64
	Seconds       float64
	Verdicts      int64
	PerNodeMinute float64
}

func FalsePositives(p Params, variant string, size int, loss float64, seed uint64, d time.Duration) (FalsePositiveResult, error) {
	r := FalsePositiveResult{Variant: variant, Nodes: size, Loss: loss, Seed: seed, Seconds: d.Seconds()}

	switch variant {
	case VariantHeartbeat:
		h, err := StartHeartbeats(size, seed, p.Period, p.MissedBeats)
		if err != nil {
			return r, err
		}
		time.Sleep(time.Duration(p.MissedBeats+2) * p.Period)
		h.Verdicts.Store(0)
		h.Net.SetLoss(loss)
		time.Sleep(d)
		r.Verdicts = h.Verdicts.Load()
		h.Stop()

	case VariantSuspicion, VariantNoSuspicion:
		mult := p.SuspicionMult
		if variant == VariantNoSuspicion {
			mult = 0
		}
		c, err := StartSWIM(size, seed, p.config(mult))
		if err != nil {
			return r, err
		}
		var mu sync.Mutex
		counting := false
		c.OnEvent(func(_ int, e swim.MemberEvent, _ time.Time) {
			if e.Event == swim.EventDead {
				mu.Lock()
				if counting {
					r.Verdicts++
				}
				mu.Unlock()
			}
		})
		mu.Lock()
		counting = true
		mu.Unlock()
		c.Net.SetLoss(loss)
		time.Sleep(d)
		mu.Lock()
		counting = false
		mu.Unlock()
		c.Stop()

	default:
		return r, fmt.Errorf("unknown variant %q", variant)
	}

	r.PerNodeMinute = float64(r.Verdicts) / float64(size) / d.Minutes()
	return r, nil
}

type ScaleResult struct {
	Nodes          int
	Seed           uint64
	PeriodMs       float64
	ProbePerPeriod float64
	SyncPerPeriod  float64
	BytesPerPeriod float64
	FirstSuspectMs float64
	FirstDeadMs    float64
	AllDeadMs      float64
	Informed       int
}

func Scale(p Params, size int, seed uint64, window time.Duration) (ScaleResult, error) {
	r := ScaleResult{Nodes: size, Seed: seed, PeriodMs: float64(p.Period.Milliseconds())}
	c, err := StartSWIM(size, seed, p.config(p.SuspicionMult))
	if err != nil {
		return r, err
	}
	defer c.Stop()

	c.Count.Reset()
	time.Sleep(window)
	periods := window.Seconds() / p.Period.Seconds()
	per := func(v int64) float64 { return float64(v) / float64(size) / periods }
	r.ProbePerPeriod = per(c.Count.Probe.Load())
	r.SyncPerPeriod = per(c.Count.Sync.Load())
	r.BytesPerPeriod = per(c.Count.Bytes.Load())

	victim := size - 1
	victimID := ID(victim)
	var mu sync.Mutex
	var firstSuspect, firstDead time.Time
	dead := map[int]time.Time{}
	allDead := make(chan struct{})
	c.OnEvent(func(observer int, e swim.MemberEvent, at time.Time) {
		if e.Member.ID != victimID || observer == victim {
			return
		}
		mu.Lock()
		defer mu.Unlock()
		switch e.Event {
		case swim.EventSuspect:
			if firstSuspect.IsZero() {
				firstSuspect = at
			}
		case swim.EventDead:
			if firstDead.IsZero() {
				firstDead = at
			}
			if _, ok := dead[observer]; !ok {
				dead[observer] = at
				if len(dead) == size-1 {
					close(allDead)
				}
			}
		}
	})

	crashed := time.Now()
	c.Nodes[victim].Stop()
	select {
	case <-allDead:
	case <-time.After(time.Minute):
	}

	mu.Lock()
	defer mu.Unlock()
	ms := func(t time.Time) float64 {
		if t.IsZero() {
			return -1
		}
		return float64(t.Sub(crashed).Microseconds()) / 1000
	}
	r.FirstSuspectMs = ms(firstSuspect)
	r.FirstDeadMs = ms(firstDead)
	r.Informed = len(dead)
	if len(dead) == size-1 {
		var last time.Time
		for _, t := range dead {
			if t.After(last) {
				last = t
			}
		}
		r.AllDeadMs = ms(last)
	} else {
		r.AllDeadMs = -1
	}
	return r, nil
}

func HeartbeatTraffic(p Params, size int, seed uint64, window time.Duration) (float64, error) {
	h, err := StartHeartbeats(size, seed, p.Period, p.MissedBeats)
	if err != nil {
		return 0, err
	}
	defer h.Stop()
	time.Sleep(p.Period)
	h.Sent.Store(0)
	time.Sleep(window)
	periods := window.Seconds() / p.Period.Seconds()
	return float64(h.Sent.Load()) / float64(size) / periods, nil
}
