// Package mqtt publishes Home Assistant MQTT Discovery configs and meter state.
package mqtt

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/metril/rtl-amr/internal/config"
	"github.com/metril/rtl-amr/internal/pipeline"
)

// Topics derives all topic names from the configured prefixes.
type Topics struct{ Prefix, Discovery string }

func (t Topics) Availability() string { return t.Prefix + "/availability" }
func (t Topics) State(id uint32) string {
	return t.Prefix + "/" + strconv.FormatUint(uint64(id), 10) + "/state"
}
func (t Topics) StateWildcard() string { return t.Prefix + "/+/state" }
func (t Topics) HAStatus() string      { return t.Discovery + "/status" }
func (t Topics) Config(id uint32, object string) string {
	return fmt.Sprintf("%s/sensor/rtl_amr/%d_%s/config", t.Discovery, id, object)
}

// ParseStateTopic extracts the meter id from "<prefix>/<id>/state".
func (t Topics) ParseStateTopic(topic string) (uint32, bool) {
	rest, ok := strings.CutPrefix(topic, t.Prefix+"/")
	if !ok {
		return 0, false
	}
	idStr, ok := strings.CutSuffix(rest, "/state")
	if !ok {
		return 0, false
	}
	id, err := strconv.ParseUint(idStr, 10, 32)
	return uint32(id), err == nil
}

// DiscoveryMsg is one retained discovery config publication.
type DiscoveryMsg struct {
	Topic   string
	Payload []byte
}

// Discovery builds the HA discovery configs for a meter.
func Discovery(t Topics, m config.Meter) []DiscoveryMsg {
	device := map[string]any{
		"identifiers":  []string{fmt.Sprintf("rtl_amr_%d", m.ID)},
		"name":         m.Name,
		"manufacturer": "Itron",
		"model":        "ERT SCM " + m.Type + " meter",
	}
	base := func(object, name string) map[string]any {
		return map[string]any{
			"name":                  name,
			"unique_id":             fmt.Sprintf("rtl_amr_%d_%s", m.ID, object),
			"has_entity_name":       true,
			"state_topic":           t.State(m.ID),
			"availability_topic":    t.Availability(),
			"payload_available":     "online",
			"payload_not_available": "offline",
			"device":                device,
			"origin":                map[string]any{"name": "rtl-amr"},
		}
	}
	rateTmpl := "{{ value_json.rate if value_json.rate is defined else None }}"

	var specs []struct {
		object string
		cfg    map[string]any
	}
	add := func(object string, cfg map[string]any) {
		specs = append(specs, struct {
			object string
			cfg    map[string]any
		}{object, cfg})
	}

	switch m.Type {
	case "electric":
		c := base("energy", "Energy")
		c["device_class"], c["state_class"], c["unit_of_measurement"] = "energy", "total_increasing", "kWh"
		c["value_template"] = "{{ value_json.total }}"
		add("energy", c)
		p := base("power", "Power")
		p["device_class"], p["state_class"], p["unit_of_measurement"] = "power", "measurement", "W"
		p["value_template"], p["expire_after"] = rateTmpl, 3600
		add("power", p)
	case "gas":
		c := base("gas", "Gas")
		c["device_class"], c["state_class"], c["unit_of_measurement"] = "gas", "total_increasing", m.Unit
		c["value_template"] = "{{ value_json.total }}"
		add("gas", c)
		f := base("flow", "Flow")
		f["device_class"], f["state_class"], f["unit_of_measurement"] = "volume_flow_rate", "measurement", "ft³/h"
		f["value_template"], f["expire_after"] = rateTmpl, 3600
		add("flow", f)
	default: // water
		c := base("water", "Water")
		c["device_class"], c["state_class"], c["unit_of_measurement"] = "water", "total_increasing", m.Unit
		c["value_template"] = "{{ value_json.total }}"
		add("water", c)
		f := base("flow", "Flow")
		f["state_class"], f["unit_of_measurement"] = "measurement", m.Unit+"/h"
		f["value_template"], f["expire_after"] = rateTmpl, 3600
		add("flow", f)
	}
	ls := base("last_seen", "Last seen")
	ls["device_class"], ls["entity_category"] = "timestamp", "diagnostic"
	ls["value_template"], ls["expire_after"] = "{{ value_json.last_seen }}", 86400
	add("last_seen", ls)

	out := make([]DiscoveryMsg, 0, len(specs))
	for _, s := range specs {
		b, _ := json.Marshal(s.cfg) // map keys marshal sorted: deterministic
		out = append(out, DiscoveryMsg{Topic: t.Config(m.ID, s.object), Payload: b})
	}
	return out
}

// statePayload is the retained JSON on <prefix>/<id>/state.
type statePayload struct {
	Total    float64  `json:"total"`
	Raw      uint32   `json:"raw"`
	Rate     *float64 `json:"rate,omitempty"`
	RateUnit string   `json:"rate_unit,omitempty"`
	Unit     string   `json:"unit"`
	LastSeen string   `json:"last_seen"`
}

// StatePayload renders an update as retained state JSON.
func StatePayload(u pipeline.Update) []byte {
	p := statePayload{Total: u.Total, Raw: u.Raw, Unit: u.Meter.Unit, LastSeen: u.At.UTC().Format(time.RFC3339)}
	if u.HasRate {
		r := u.Rate
		p.Rate, p.RateUnit = &r, pipeline.RateUnit(u.Meter)
	}
	b, _ := json.Marshal(p)
	return b
}

// ParseState extracts "total" from a retained state payload.
func ParseState(b []byte) (float64, bool) {
	var p struct {
		Total *float64 `json:"total"`
	}
	if json.Unmarshal(b, &p) != nil || p.Total == nil || *p.Total < 0 {
		return 0, false
	}
	return *p.Total, true
}

// Guard enforces the monotonic rule: never publish a total lower than the
// highest total seen (retained on the broker or published by us).
type Guard struct {
	mu    sync.Mutex
	floor map[uint32]float64
}

func NewGuard() *Guard { return &Guard{floor: map[uint32]float64{}} }

// Seed raises the floor and reports whether it changed.
func (g *Guard) Seed(id uint32, total float64) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if total > g.floor[id] {
		g.floor[id] = total
		return true
	}
	return false
}

// Allow reports whether publishing total is permitted.
func (g *Guard) Allow(id uint32, total float64) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return total >= g.floor[id]-1e-9
}

// Observe records a published total.
func (g *Guard) Observe(id uint32, total float64) { g.Seed(id, total) }

// Reset forces the floor to total (used when a sustained regression is accepted).
func (g *Guard) Reset(id uint32, total float64) {
	g.mu.Lock()
	g.floor[id] = total
	g.mu.Unlock()
}

// seedGate holds state publishes until retained state has had a chance to seed
// the guard: it opens once every meter's retained state was seen, or when
// Open is called (after a settle time).
type seedGate struct {
	mu   sync.Mutex
	need map[uint32]bool
	open bool
}

func newSeedGate(meters []config.Meter) *seedGate {
	g := &seedGate{need: map[uint32]bool{}}
	for _, m := range meters {
		g.need[m.ID] = false
	}
	return g
}

// Seen records that retained state for id arrived.
func (g *seedGate) Seen(id uint32) {
	g.mu.Lock()
	if _, ok := g.need[id]; ok {
		g.need[id] = true
	}
	g.mu.Unlock()
}

// AllSeen reports whether every meter's retained state has arrived.
func (g *seedGate) AllSeen() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	for _, v := range g.need {
		if !v {
			return false
		}
	}
	return true
}

func (g *seedGate) Open() { g.mu.Lock(); g.open = true; g.mu.Unlock() }

func (g *seedGate) IsOpen() bool { g.mu.Lock(); defer g.mu.Unlock(); return g.open }
