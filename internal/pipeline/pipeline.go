// Package pipeline turns raw SCM counter readings into validated updates:
// dedupe, regression/jump rejection, scaling and rate estimation.
package pipeline

import (
	"log/slog"
	"math"
	"strings"
	"time"

	"github.com/metril/rtl-amr/internal/config"
)

// Kind classifies an Update.
type Kind int

const (
	// KindReading is a genuine counter change.
	KindReading Kind = iota
	// KindDecay is a rate-only update while no counter tick arrives.
	KindDecay
	// KindSeen is a heartbeat: meter heard, counter unchanged.
	KindSeen
)

// Update is emitted for sinks (MQTT, VictoriaMetrics).
type Update struct {
	Meter   config.Meter
	Kind    Kind
	Raw     uint32
	Total   float64 // raw * multiplier
	Rate    float64 // W (electric), ft3/h (gas), unit/h (water)
	HasRate bool
	At      time.Time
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

// ft3PerUnit converts a gas volume unit to cubic feet.
func ft3PerUnit(unit string) float64 {
	switch strings.ToLower(unit) {
	case "ccf":
		return 100
	case "mcf":
		return 1000
	case "m3", "m³":
		return 35.3147
	}
	return 1 // CF / ft3 / ft³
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

type state struct {
	have       bool
	raw        uint32
	floor      float64
	haveTick   bool
	lastChange time.Time
	rate       float64
	hasRate    bool
	lastPub    time.Time
	pendRaw    uint32
	pendN      int
}

// Pipeline holds per-meter state. Not safe for concurrent use; own it from one goroutine.
type Pipeline struct {
	Log          *slog.Logger
	PublishEvery time.Duration // min gap for Seen/Decay updates
	ConfirmJumps int           // identical out-of-range readings required to accept a big jump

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

func (p *Pipeline) update(m config.Meter, s *state, k Kind, now time.Time) Update {
	s.lastPub = now
	return Update{Meter: m, Kind: k, Raw: s.raw, Total: float64(s.raw) * m.Multiplier, Rate: s.rate, HasRate: s.hasRate, At: now}
}

// Handle processes one decoded reading.
func (p *Pipeline) Handle(id, raw uint32, now time.Time) (Update, bool) {
	m, ok := p.meters[id]
	if !ok {
		return Update{}, false
	}
	s := p.st[id]
	total := float64(raw) * m.Multiplier

	if total < s.floor-1e-9 {
		p.Log.Warn("reading below retained total, rejected", "meter", id, "total", total, "floor", s.floor)
		return Update{}, false
	}
	if !s.have {
		s.have, s.raw, s.lastChange = true, raw, now
		return p.update(m, s, KindReading, now), true
	}
	switch {
	case raw == s.raw:
		s.pendN = 0
		if now.Sub(s.lastPub) >= p.PublishEvery {
			return p.update(m, s, KindSeen, now), true
		}
		return Update{}, false
	case raw < s.raw:
		p.Log.Warn("counter regression, rejected", "meter", id, "raw", raw, "last", s.raw)
		return Update{}, false
	}

	delta := raw - s.raw
	if delta > m.MaxDelta {
		if s.pendN > 0 && s.pendRaw == raw {
			s.pendN++
		} else {
			s.pendRaw, s.pendN = raw, 1
		}
		if s.pendN < p.ConfirmJumps {
			p.Log.Warn("implausible jump, rejected", "meter", id, "raw", raw, "last", s.raw, "delta", delta, "max", m.MaxDelta)
			return Update{}, false
		}
		p.Log.Warn("jump confirmed by repeats, accepted", "meter", id, "raw", raw, "last", s.raw)
		s.haveTick, s.hasRate = false, false
	} else if s.haveTick {
		s.rate = RateOf(m, float64(delta)*m.Multiplier, now.Sub(s.lastChange).Seconds())
		s.hasRate = true
	}
	s.pendN = 0
	s.raw, s.lastChange, s.haveTick = raw, now, true
	return p.update(m, s, KindReading, now), true
}

// Tick emits decayed-rate updates for meters that have gone without a counter
// tick: the rate cannot exceed one count over the elapsed time.
func (p *Pipeline) Tick(now time.Time) []Update {
	var out []Update
	for id, s := range p.st {
		if !s.have || !s.hasRate || now.Sub(s.lastPub) < p.PublishEvery {
			continue
		}
		m := p.meters[id]
		bound := RateOf(m, m.Multiplier, now.Sub(s.lastChange).Seconds())
		if math.IsNaN(bound) || bound >= s.rate {
			continue
		}
		s.rate = bound
		out = append(out, p.update(m, s, KindDecay, now))
	}
	return out
}
