package pipeline

import (
	"io"
	"log/slog"
	"math"
	"testing"
	"time"

	"github.com/metril/rtl-amr/internal/config"
)

var (
	elec = config.Meter{ID: 1, Name: "E", Type: "electric", Multiplier: 1, Unit: "kWh", MaxDelta: 100}
	gas  = config.Meter{ID: 2, Name: "G", Type: "gas", Multiplier: 0.01, Unit: "CCF", MaxDelta: 1000}
	t0   = time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
)

func newP() *Pipeline {
	return New(slog.New(slog.NewTextHandler(io.Discard, nil)), []config.Meter{elec, gas})
}

func near(a, b float64) bool { return math.Abs(a-b) < 1e-6*math.Max(1, math.Abs(b)) }

func TestFirstReadingAndMultiplier(t *testing.T) {
	t.Parallel()
	p := newP()
	u, ok := p.Handle(2, 12345, t0)
	if !ok || u.Kind != KindReading || !near(u.Total, 123.45) || !u.HasRate || u.Rate != 0 {
		t.Fatalf("%+v %v", u, ok)
	}
	if _, ok := p.Handle(99, 1, t0); ok {
		t.Fatal("unknown meter accepted")
	}
}

func TestDedupe(t *testing.T) {
	t.Parallel()
	p := newP()
	p.Handle(1, 100, t0)
	if _, ok := p.Handle(1, 100, t0.Add(10*time.Second)); ok {
		t.Fatal("duplicate within 60s should be dropped")
	}
	u, ok := p.Handle(1, 100, t0.Add(61*time.Second))
	if !ok || u.Kind != KindSeen {
		t.Fatalf("expected Seen heartbeat, got %+v %v", u, ok)
	}
}

func TestRegressionRejected(t *testing.T) {
	t.Parallel()
	p := newP()
	p.Handle(1, 100, t0)
	if _, ok := p.Handle(1, 99, t0.Add(time.Minute)); ok {
		t.Fatal("regression accepted")
	}
	if u, ok := p.Handle(1, 101, t0.Add(2*time.Minute)); !ok || u.Raw != 101 {
		t.Fatal("recovery failed")
	}
}

func TestJumpRejectedUntilConfirmed(t *testing.T) {
	t.Parallel()
	p := newP()
	p.Handle(1, 100, t0)
	for i := 1; i <= 2; i++ {
		if _, ok := p.Handle(1, 5000, t0.Add(time.Duration(i)*30*time.Second)); ok {
			t.Fatalf("jump accepted on repeat %d", i)
		}
	}
	u, ok := p.Handle(1, 5000, t0.Add(90*time.Second))
	if !ok || u.Raw != 5000 || u.HasRate {
		t.Fatalf("confirmed jump: %+v %v", u, ok)
	}
	// a different outlier resets confirmation
	p2 := newP()
	p2.Handle(1, 100, t0)
	p2.Handle(1, 5000, t0.Add(time.Second))
	p2.Handle(1, 6000, t0.Add(2*time.Second))
	if _, ok := p2.Handle(1, 5000, t0.Add(3*time.Second)); ok {
		t.Fatal("non-consecutive repeats must not confirm")
	}
}

func TestSeedFloor(t *testing.T) {
	t.Parallel()
	p := newP()
	p.Seed(1, 500)
	if _, ok := p.Handle(1, 499, t0); ok {
		t.Fatal("below retained floor accepted")
	}
	if _, ok := p.Handle(1, 500, t0); !ok {
		t.Fatal("equal to floor rejected")
	}
}

func TestElectricRate(t *testing.T) {
	t.Parallel()
	p := newP()
	p.Handle(1, 100, t0)
	// first tick establishes the reference, no rate yet
	u, _ := p.Handle(1, 101, t0.Add(10*time.Minute))
	if u.HasRate {
		t.Fatal("rate from startup baseline")
	}
	// 1 kWh in 20 min = 3 kW
	u, ok := p.Handle(1, 102, t0.Add(30*time.Minute))
	if !ok || !u.HasRate || !near(u.Rate, 3000) {
		t.Fatalf("%+v", u)
	}
}

func TestGasRate(t *testing.T) {
	t.Parallel()
	p := newP()
	p.Handle(2, 1000, t0)
	// 2 ft3 per step: each one is 8 ft3/h over the 15 min window
	u, _ := p.Handle(2, 1002, t0.Add(time.Minute))
	if !u.HasRate || !near(u.Rate, 8) {
		t.Fatalf("%+v", u)
	}
	second := t0.Add(time.Minute + 224*time.Second)
	u, _ = p.Handle(2, 1004, second)
	if !near(u.Rate, 16) {
		t.Fatalf("%+v", u)
	}
	got := p.Tick(t0.Add(time.Minute + flowWindow))
	if len(got) != 1 || got[0].Kind != KindDecay || !near(got[0].Rate, 8) {
		t.Fatalf("first count must leave the window: %+v", got)
	}
	got = p.Tick(second.Add(flowWindow))
	if len(got) != 1 || !got[0].HasRate || got[0].Rate != 0 || !got[0].At.Equal(second) {
		t.Fatalf("%+v", got)
	}
	if got := p.Tick(second.Add(24 * time.Hour)); len(got) != 0 {
		t.Fatalf("repeated emission: %+v", got)
	}
	if RateUnit(gas) != "ft³/h" || RateUnit(elec) != "W" {
		t.Fatal("units")
	}
}

// Flow integrated over time (held between publishes) equals the rise in Total.
func TestGasFlowIntegratesToTotal(t *testing.T) {
	t.Parallel()
	p := newP()
	p.SilenceAfter = 30 * time.Minute
	var area, rate, total float64
	var last time.Time
	record := func(u Update) {
		if !u.HasRate {
			t.Fatalf("gas rate must always be known: %+v", u)
		}
		if !last.IsZero() {
			area += rate * u.Now.Sub(last).Hours()
		}
		rate, total, last = u.Rate, u.Total, u.Now
	}
	raw := uint32(1000)
	now := t0
	run := func(d time.Duration, heard, count time.Duration) {
		for e := time.Second; e <= d; e += time.Second {
			now = now.Add(time.Second)
			if count > 0 && e%count == 0 {
				raw += 2
			}
			if heard > 0 && e%heard == 0 {
				if u, ok := p.Handle(2, raw, now); ok {
					record(u)
				}
			}
			if e%(10*time.Second) == 0 {
				for _, u := range p.Tick(now) {
					record(u)
				}
			}
		}
	}
	u, _ := p.Handle(2, raw, now)
	record(u)
	start := total
	run(40*time.Minute, 7*time.Second, 224*time.Second) // burst
	run(2*time.Hour, 45*time.Second, 0)
	raw += 6 // used while unheard
	run(18*time.Hour, 0, 0)
	run(10*time.Minute, 13*time.Second, 3*time.Minute)
	run(time.Hour, 0, 0)
	rise := (total - start) * 100 // CCF to ft3
	if rise <= 0 || math.Abs(area-rise) > 0.02*rise || rate != 0 {
		t.Fatalf("integrated %v ft3, total rose %v ft3, final rate %v", area, rise, rate)
	}
}

func TestGasZeroWhileHeard(t *testing.T) {
	t.Parallel()
	p := newP()
	p.Handle(2, 1000, t0)
	p.Handle(2, 1002, t0.Add(time.Second))
	u, ok := p.Handle(2, 1002, t0.Add(time.Second+flowWindow))
	if !ok || u.Kind != KindDecay || !u.HasRate || u.Rate != 0 {
		t.Fatalf("%+v", u)
	}
	u, ok = p.Handle(2, 1002, t0.Add(18*time.Hour))
	if !ok || u.Kind != KindSeen || !u.HasRate || u.Rate != 0 {
		t.Fatalf("%+v", u)
	}
}

// A heartbeat dropped by PublishEvery must not hide a count leaving the window.
func TestGasSuppressedHeartbeat(t *testing.T) {
	t.Parallel()
	p := newP()
	p.Handle(2, 1000, t0)
	p.Handle(2, 1002, t0.Add(time.Second))
	p.Handle(2, 1002, t0.Add(flowWindow-time.Second)) // published, rate still 8
	now := t0.Add(flowWindow + 2*time.Second)
	if _, ok := p.Handle(2, 1002, now); ok {
		t.Fatal("heartbeat should be rate limited")
	}
	got := p.Tick(now)
	if len(got) != 1 || got[0].Kind != KindDecay || got[0].Rate != 0 || !got[0].At.Equal(now) {
		t.Fatalf("%+v", got)
	}
}

func TestGasFloorSeededDeltaCounts(t *testing.T) {
	t.Parallel()
	p := newP()
	p.Seed(2, 10)
	u, ok := p.Handle(2, 1002, t0)
	if !ok || !u.HasRate || !near(u.Rate, 8) {
		t.Fatalf("%+v %v", u, ok)
	}
}

func TestGasJumpAndRebaseAddNoFlow(t *testing.T) {
	t.Parallel()
	p := newP()
	p.Handle(2, 1000, t0)
	p.Handle(2, 1002, t0.Add(time.Second))
	var u Update
	for i := 2; i <= 4; i++ {
		u, _ = p.Handle(2, 9000, t0.Add(time.Duration(i)*time.Second))
	}
	if u.Raw != 9000 || !u.HasRate || u.Rate != 0 {
		t.Fatalf("jump: %+v", u)
	}
	p.Handle(2, 9002, t0.Add(5*time.Second))
	for i := 6; i <= 8; i++ {
		u, _ = p.Handle(2, 10, t0.Add(time.Duration(i)*time.Second))
	}
	if !u.Rebased || !u.HasRate || u.Rate != 0 {
		t.Fatalf("rebase: %+v", u)
	}
	if got := p.Tick(t0.Add(time.Hour)); len(got) != 0 {
		t.Fatalf("%+v", got)
	}
}

// Only gas uses the window: water keeps the tick-to-tick rate and decay.
func TestWaterRateUnchanged(t *testing.T) {
	t.Parallel()
	water := config.Meter{ID: 3, Name: "W", Type: "water", Multiplier: 1, Unit: "gal", MaxDelta: 100}
	p := New(slog.New(slog.NewTextHandler(io.Discard, nil)), []config.Meter{water})
	p.SilenceAfter = 30 * time.Minute
	if u, _ := p.Handle(3, 100, t0); u.HasRate {
		t.Fatalf("%+v", u)
	}
	p.Handle(3, 101, t0.Add(time.Minute))
	if u, _ := p.Handle(3, 102, t0.Add(2*time.Minute)); !u.HasRate || !near(u.Rate, 60) {
		t.Fatalf("%+v", u)
	}
	if got := p.Tick(t0.Add(12 * time.Minute)); len(got) != 1 || !near(got[0].Rate, 6) {
		t.Fatalf("%+v", got)
	}
	if got := p.Tick(t0.Add(time.Hour)); len(got) != 1 || got[0].HasRate {
		t.Fatalf("%+v", got)
	}
}

func TestDecay(t *testing.T) {
	t.Parallel()
	p := newP()
	p.Handle(1, 100, t0)
	p.Handle(1, 101, t0.Add(time.Minute))
	last := t0.Add(21 * time.Minute)
	u, _ := p.Handle(1, 102, last) // 1 kWh / 20min = 3000 W
	if !near(u.Rate, 3000) {
		t.Fatalf("%+v", u)
	}
	// 10 min after tick: bound = 3.6e6/600 = 6000 W > 3000 -> no decay
	if got := p.Tick(last.Add(10 * time.Minute)); len(got) != 0 {
		t.Fatalf("unexpected decay %+v", got)
	}
	// 1h after tick: bound = 1000 W < 3000
	got := p.Tick(last.Add(time.Hour))
	if len(got) != 1 || got[0].Kind != KindDecay || !near(got[0].Rate, 1000) || got[0].Raw != 102 {
		t.Fatalf("%+v", got)
	}
	// rate-limited to once per PublishEvery
	if got := p.Tick(last.Add(time.Hour + 30*time.Second)); len(got) != 0 {
		t.Fatal("decay not rate limited")
	}
	got = p.Tick(last.Add(2 * time.Hour))
	if len(got) != 1 || !near(got[0].Rate, 500) {
		t.Fatalf("%+v", got)
	}
}

func TestAtIsLastHeardNotNow(t *testing.T) {
	t.Parallel()
	p := newP()
	p.Handle(1, 100, t0)
	heard := t0.Add(5 * time.Minute)
	u, ok := p.Handle(1, 100, heard) // duplicate heartbeat
	if !ok || !u.At.Equal(heard) || !u.Now.Equal(heard) {
		t.Fatalf("%+v", u)
	}
	p.Handle(1, 101, t0.Add(10*time.Minute))
	p.Handle(1, 102, t0.Add(30*time.Minute))
	d := p.Tick(t0.Add(3 * time.Hour))
	if len(d) != 1 || !d[0].At.Equal(t0.Add(30*time.Minute)) || !d[0].Now.Equal(t0.Add(3*time.Hour)) {
		t.Fatalf("decay At must be last heard: %+v", d)
	}
}

func TestSilenceClearsRate(t *testing.T) {
	t.Parallel()
	p := newP()
	p.SilenceAfter = 30 * time.Minute
	p.Handle(1, 100, t0)
	p.Handle(1, 101, t0.Add(time.Minute))
	p.Handle(1, 102, t0.Add(21*time.Minute))
	got := p.Tick(t0.Add(2 * time.Hour))
	if len(got) != 1 || got[0].HasRate {
		t.Fatalf("rate must be cleared after silence: %+v", got)
	}
	if got := p.Tick(t0.Add(4 * time.Hour)); len(got) != 0 {
		t.Fatal("no further decay after silence")
	}
}

func TestFirstReadingChecksFloor(t *testing.T) {
	t.Parallel()
	p := newP()
	p.Seed(1, 1000)
	for i := 1; i <= 2; i++ {
		if _, ok := p.Handle(1, 5000, t0.Add(time.Duration(i)*time.Second)); ok {
			t.Fatal("implausible first reading accepted")
		}
	}
	if u, ok := p.Handle(1, 5000, t0.Add(3*time.Second)); !ok || u.Raw != 5000 {
		t.Fatal("confirmed first reading should be accepted")
	}
	p2 := newP()
	p2.Seed(1, 1000)
	if _, ok := p2.Handle(1, 1050, t0); !ok {
		t.Fatal("plausible first reading rejected")
	}
}

func TestSustainedRegressionRebases(t *testing.T) {
	t.Parallel()
	p := newP()
	p.Seed(1, 1000)
	p.Handle(1, 1000, t0)
	for i := 1; i <= 2; i++ {
		if _, ok := p.Handle(1, 10, t0.Add(time.Duration(i)*time.Minute)); ok {
			t.Fatal("regression accepted early")
		}
	}
	u, ok := p.Handle(1, 10, t0.Add(3*time.Minute))
	if !ok || !u.Rebased || u.Raw != 10 || u.Total != 10 {
		t.Fatalf("%+v %v", u, ok)
	}
	if u, ok := p.Handle(1, 11, t0.Add(4*time.Minute)); !ok || u.Total != 11 {
		t.Fatalf("floor must be cleared after rebase: %+v %v", u, ok)
	}
}

func TestCounterWrap(t *testing.T) {
	t.Parallel()
	p := newP()
	p.Handle(1, counterSpan-3, t0)
	u, ok := p.Handle(1, 2, t0.Add(time.Minute)) // +5 across the wrap
	if !ok || u.Total != float64(counterSpan+2) || u.Raw != 2 {
		t.Fatalf("wrap not handled: %+v %v", u, ok)
	}
	u, ok = p.Handle(1, 3, t0.Add(2*time.Minute))
	if !ok || u.Total != float64(counterSpan+3) {
		t.Fatalf("%+v", u)
	}
	// restart after wrap: retained floor lines the offset up
	p2 := newP()
	p2.Seed(1, float64(counterSpan+3))
	if u, ok := p2.Handle(1, 4, t0); !ok || u.Total != float64(counterSpan+4) {
		t.Fatalf("restart after wrap: %+v %v", u, ok)
	}
}

// Heartbeats share the publish timer with Tick and must not keep an old rate alive.
func TestUnchangedReadingsDecayRate(t *testing.T) {
	t.Parallel()
	for _, every := range []time.Duration{5, 15, 30, 60} {
		every *= time.Second
		p := newP()
		p.Handle(1, 1000, t0)
		p.Handle(1, 1001, t0.Add(18*time.Second))
		last := t0.Add(36 * time.Second)
		p.Handle(1, 1002, last) // 1 kWh in 18 s = 200 kW
		var rate float64
		check := func(u Update) {
			rate = u.Rate
			if bound := RateOf(elec, elec.Multiplier, u.Now.Sub(last).Seconds()); u.Rate > bound+1e-9 {
				t.Fatalf("every %s: %v after %s, bound %v", every, u.Rate, u.Now.Sub(last), bound)
			}
		}
		for d := time.Second; d <= time.Hour; d += time.Second {
			now := last.Add(d)
			if d%every == 0 {
				if u, ok := p.Handle(1, 1002, now); ok {
					if !u.At.Equal(now) {
						t.Fatalf("At must be last heard: %+v", u)
					}
					check(u)
				}
			}
			if d%(10*time.Second) == 0 {
				for _, u := range p.Tick(now) {
					check(u)
				}
			}
		}
		if rate > 1100 {
			t.Fatalf("every %s: rate %v after 1h", every, rate)
		}
	}
}
