package sim

import (
	"math"
	"testing"
	"time"
)

func fast() Params {
	p := DefaultParams()
	p.Period = 50 * time.Millisecond
	p.Timeout = 20 * time.Millisecond
	p.SyncInterval = time.Second
	return p
}

func TestNoFalsePositivesWithoutLoss(t *testing.T) {
	for _, v := range []string{VariantSuspicion, VariantNoSuspicion, VariantHeartbeat} {
		r, err := FalsePositives(fast(), v, 8, 0, 1, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		if r.Verdicts != 0 {
			t.Fatalf("%s: %d false verdicts with no loss", v, r.Verdicts)
		}
	}
}

func TestHeavyLossProducesFalsePositives(t *testing.T) {
	r, err := FalsePositives(fast(), VariantHeartbeat, 8, 0.6, 1, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if r.Verdicts == 0 {
		t.Fatal("60% loss produced no false verdicts for heartbeats")
	}
}

func TestScaleDetectsCrash(t *testing.T) {
	r, err := Scale(fast(), 8, 1, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if r.Informed != 7 || r.AllDeadMs <= 0 || r.FirstDeadMs > r.AllDeadMs || r.FirstSuspectMs > r.FirstDeadMs {
		t.Fatalf("result = %+v", r)
	}
	if r.ProbePerPeriod < 1 || r.ProbePerPeriod > 4 {
		t.Fatalf("probe messages per node per period = %.2f", r.ProbePerPeriod)
	}
}

func TestHeartbeatTrafficIsAllToAll(t *testing.T) {
	got, err := HeartbeatTraffic(fast(), 8, 1, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if math.Abs(got-7) > 1 {
		t.Fatalf("heartbeats per node per period = %.2f, want about 7", got)
	}
}
