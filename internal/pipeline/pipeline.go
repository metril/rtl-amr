// Package pipeline turns raw SCM counter readings into validated updates:
// dedupe, regression/jump rejection, scaling and rate estimation. Gas flow is
// what was counted in the last flowWindow; electric and water rates are taken
// between counter ticks and decay while no tick arrives.
package pipeline

import (
	"log/slog"
	"math"
	"time"

	"github.com/metril/rtl-amr/internal/config"
)

// Kind classifies an Update.
type Kind int

const (
	// KindReading is a genuine counter change.
	KindReading Kind = iota
	// KindDecay is a rate-only update: the rate fell without a new count.
	KindDecay
	// KindSeen is a heartbeat: meter heard, counter unchanged.
	KindSeen
)

// Update is emitted for sinks (MQTT, VictoriaMetrics).
type Update struct {
	Meter   config.Meter
	Kind    Kind
	Raw     uint32
	Total   float64 // (raw + wraps*2^24) * multiplier
	Rate    float64 // W (electric), ft3/h (gas), unit/h (water)
	HasRate bool
	At      time.Time // when the meter was last heard (drives last_seen)
	Now     time.Time // processing time (used for the VM timestamp)
	Rebased bool      // a sustained regression was accepted as the new baseline
}

// RateUnit is the unit string for Update.Rate.
func RateUnit(m config.Meter) string {
	switch m.Type {
	case "electric":
		return "W"
	case "gas":
		return "ft³/h"
	}
	return m.Unit + "/h"
}

// ft3PerUnit converts a gas unit (as normalised by config) to cubic feet.
func ft3PerUnit(unit string) float64 {
	switch unit {
	case "CCF":
		return 100
	case "MCF":
		return 1000
	case "m³":
		return 35.3147
	}
	return 1 // ft³
}

// RateOf converts a volume/energy delta (in meter units) over secs into the
// meter's rate unit.
func RateOf(m config.Meter, delta, secs float64) float64 {
	if secs <= 0 {
		return 0
	}
	switch m.Type {
	case "electric":
		return delta * 3.6e6 / secs
	case "gas":
		return delta * ft3PerUnit(m.Unit) * 3600 / secs
	}
	return delta * 3600 / secs
}

const counterSpan = 1 << 24 // SCM consumption is a 24-bit counter

// flowWindow is the span gas flow is averaged over: about four 2 ft³ steps of a
// water heater burner. Any window gives the same integral.
const flowWindow = 15 * time.Minute

// count is a counter increase accepted at a given time.
type count struct {
	at    time.Time
	delta uint64
}

type state struct {
	have       bool
	raw        uint32
	eff        uint64 // raw + offset
	offset     uint64 // accumulated 24-bit wraps
	floor      float64
	haveTick   bool
	lastChange time.Time
	lastHeard  time.Time
	rate       float64
	hasRate    bool
	lastPub    time.Time
	pendRaw    uint32
	pendN      int
	counts     []count // gas only: increases still inside flowWindow
}

// Pipeline holds per-meter state. Not safe for concurrent use; own it from one goroutine.
type Pipeline struct {
	Log          *slog.Logger
	PublishEvery time.Duration // min gap for Seen/Decay updates
	ConfirmJumps int           // identical out-of-range readings required to accept a jump/regression
	SilenceAfter time.Duration // clear a non-gas rate after this much silence (0 = never)

	meters map[uint32]config.Meter
	st     map[uint32]*state
}

// New creates a Pipeline for the given meters.
func New(log *slog.Logger, meters []config.Meter) *Pipeline {
	p := &Pipeline{Log: log, PublishEvery: time.Minute, ConfirmJumps: 3, meters: map[uint32]config.Meter{}, st: map[uint32]*state{}}
	for _, m := range meters {
		p.meters[m.ID] = m
		p.st[m.ID] = &state{}
	}
	return p
}

// Seed raises the monotonic floor for a meter (from a retained MQTT state).
func (p *Pipeline) Seed(id uint32, total float64) {
	if s, ok := p.st[id]; ok && total > s.floor {
		s.floor = total
	}
}

// windowRate drops the counts that have left flowWindow and returns the flow of
// the rest.
func windowRate(m config.Meter, s *state, now time.Time) float64 {
	for len(s.counts) > 0 && now.Sub(s.counts[0].at) >= flowWindow {
		s.counts = s.counts[1:]
	}
	var sum uint64
	for _, c := range s.counts {
		sum += c.delta
	}
	return RateOf(m, float64(sum)*m.Multiplier, flowWindow.Seconds())
}

func (p *Pipeline) update(m config.Meter, s *state, k Kind, now time.Time) Update {
	s.lastPub = now
	if m.Type == "gas" { // so s.rate is always the last published flow
		s.rate, s.hasRate = windowRate(m, s, now), true
	}
	return Update{Meter: m, Kind: k, Raw: s.raw, Total: float64(s.eff) * m.Multiplier, Rate: s.rate, HasRate: s.hasRate, At: s.lastHeard, Now: now}
}

// initialOffset picks the wrap offset for the first reading so that it lines
// up with the retained floor (the counter may have wrapped before a restart).
func initialOffset(raw uint32, floorRaw float64) uint64 {
	if floorRaw <= 0 {
		return 0
	}
	k := uint64(floorRaw / counterSpan)
	for _, off := range []uint64{k * counterSpan, (k + 1) * counterSpan} {
		if float64(uint64(raw)+off) >= floorRaw-1e-6 {
			return off
		}
	}
	return k * counterSpan
}

// confirmed counts identical consecutive out-of-range readings and reports
// whether they have repeated often enough to be believed.
func (p *Pipeline) confirmed(s *state, raw uint32) bool {
	if s.pendN > 0 && s.pendRaw == raw {
		s.pendN++
	} else {
		s.pendRaw, s.pendN = raw, 1
	}
	return s.pendN >= p.ConfirmJumps
}

// Handle processes one decoded reading.
func (p *Pipeline) Handle(id, raw uint32, now time.Time) (Update, bool) {
	m, ok := p.meters[id]
	if !ok {
		return Update{}, false
	}
	s := p.st[id]
	s.lastHeard = now

	// Reference count to compare against: last accepted, or the retained floor.
	var ref uint64
	hasRef := s.have
	floorRaw := s.floor / m.Multiplier
	if s.have {
		ref = s.eff
		// 24-bit rollover: a large drop that lands just past zero is a wrap.
		if raw < s.raw && s.raw-raw > counterSpan/2 && uint64(raw)+counterSpan-uint64(s.raw) <= uint64(m.MaxDelta) {
			s.offset += counterSpan
		}
	} else if s.floor > 0 {
		s.offset = initialOffset(raw, floorRaw)
		ref, hasRef = uint64(math.Ceil(floorRaw-1e-6)), true
	}
	eff := uint64(raw) + s.offset

	if !hasRef { // very first reading, nothing to compare with
		s.have, s.raw, s.eff, s.lastChange = true, raw, eff, now
		return p.update(m, s, KindReading, now), true
	}
	if s.have && eff == ref {
		s.pendN = 0
		if now.Sub(s.lastPub) >= p.PublishEvery {
			// This resets the timer Tick waits on, so decay here too.
			k := KindSeen
			if m.Type == "gas" {
				if windowRate(m, s, now) != s.rate {
					k = KindDecay
				}
			} else if decay(m, s, now) {
				k = KindDecay
			}
			return p.update(m, s, k, now), true
		}
		return Update{}, false
	}
	if eff < ref {
		if !p.confirmed(s, raw) {
			p.Log.Warn("counter regression, rejected", "meter", id, "raw", raw, "last", s.raw, "floor", s.floor)
			return Update{}, false
		}
		p.Log.Warn("sustained regression, re-baselining", "meter", id, "raw", raw)
		s.floor, s.offset, s.pendN = 0, 0, 0
		s.counts = nil
		s.have, s.raw, s.eff, s.lastChange, s.haveTick, s.hasRate = true, raw, uint64(raw), now, false, false
		u := p.update(m, s, KindReading, now)
		u.Rebased = true
		return u, true
	}

	delta := eff - ref
	switch {
	case delta > uint64(m.MaxDelta):
		if !p.confirmed(s, raw) {
			p.Log.Warn("implausible jump, rejected", "meter", id, "raw", raw, "ref", ref, "delta", delta, "max", m.MaxDelta)
			return Update{}, false
		}
		p.Log.Warn("jump confirmed by repeats, accepted", "meter", id, "raw", raw)
		s.haveTick, s.hasRate = false, false
		s.counts = nil
	case m.Type == "gas":
		if delta > 0 {
			s.counts = append(s.counts, count{now, delta})
		}
	case s.have && s.haveTick:
		s.rate = RateOf(m, float64(delta)*m.Multiplier, now.Sub(s.lastChange).Seconds())
		s.hasRate = true
	}
	first := !s.have
	s.pendN = 0
	s.have, s.raw, s.eff, s.lastChange = true, raw, eff, now
	s.haveTick = !first // the first observation is not a real tick
	return p.update(m, s, KindReading, now), true
}

// decay lowers the rate to its bound, one count over the time since the last
// counter tick, and reports whether it did.
func decay(m config.Meter, s *state, now time.Time) bool {
	if !s.hasRate {
		return false
	}
	bound := RateOf(m, m.Multiplier, now.Sub(s.lastChange).Seconds())
	if math.IsNaN(bound) || bound >= s.rate {
		return false
	}
	s.rate = bound
	return true
}

// Tick emits rate-only updates. A gas flow is published as soon as a count
// leaves flowWindow, ignoring PublishEvery so the flow integrates to the total.
// Other meters decay once they go without a counter tick: the rate cannot
// exceed one count over the elapsed time. Once such a meter has been silent
// longer than SilenceAfter the rate is cleared instead.
func (p *Pipeline) Tick(now time.Time) []Update {
	var out []Update
	for id, s := range p.st {
		if !s.have || !s.hasRate {
			continue
		}
		m := p.meters[id]
		if m.Type == "gas" {
			if windowRate(m, s, now) != s.rate {
				out = append(out, p.update(m, s, KindDecay, now))
			}
			continue
		}
		if now.Sub(s.lastPub) < p.PublishEvery {
			continue
		}
		if p.SilenceAfter > 0 && now.Sub(s.lastHeard) > p.SilenceAfter {
			s.hasRate, s.rate = false, 0
			out = append(out, p.update(m, s, KindDecay, now))
			continue
		}
		if !decay(m, s, now) {
			continue
		}
		out = append(out, p.update(m, s, KindDecay, now))
	}
	return out
}
