package mqtt

import (
	"bytes"
	"encoding/json"
	"flag"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/metril/rtl-amr/internal/config"
	"github.com/metril/rtl-amr/internal/pipeline"
)

var update = flag.Bool("update", false, "rewrite golden files")

var topics = Topics{Prefix: "rtl_amr", Discovery: "homeassistant"}

func golden(t *testing.T, name string, got []byte) {
	t.Helper()
	var pretty bytes.Buffer
	if err := json.Indent(&pretty, got, "", "  "); err != nil {
		t.Fatal(err)
	}
	pretty.WriteByte('\n')
	path := filepath.Join("testdata", name)
	if *update {
		_ = os.MkdirAll("testdata", 0o755)
		if err := os.WriteFile(path, pretty.Bytes(), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(want, pretty.Bytes()) {
		t.Fatalf("%s mismatch (run go test -update):\n%s", name, pretty.String())
	}
}

func TestDiscoveryGolden(t *testing.T) {
	t.Parallel()
	meters := map[string]config.Meter{
		"electric": {ID: 12345678, Name: "House", Type: "electric", Multiplier: 1, Unit: "kWh"},
		"gas":      {ID: 87654321, Name: "Gas Meter", Type: "gas", Multiplier: 0.01, Unit: "CCF"},
	}
	for name, m := range meters {
		msgs := Discovery(topics, m)
		for _, d := range msgs {
			if !json.Valid(d.Payload) {
				t.Fatalf("invalid json %s", d.Topic)
			}
			var obj string
			for i := len(d.Topic) - len("/config") - 1; i >= 0; i-- {
				if d.Topic[i] == '/' {
					obj = d.Topic[i+1 : len(d.Topic)-len("/config")]
					break
				}
			}
			obj = strings.TrimPrefix(obj, strconv.FormatUint(uint64(m.ID), 10)+"_")
			golden(t, name+"_"+obj+".json", d.Payload)
		}
		if len(msgs) != 3 {
			t.Fatalf("%s: %d entities", name, len(msgs))
		}
	}
}

func TestTopics(t *testing.T) {
	t.Parallel()
	if got := topics.Config(5, "energy"); got != "homeassistant/sensor/rtl_amr/5_energy/config" {
		t.Fatal(got)
	}
	if topics.State(5) != "rtl_amr/5/state" || topics.Availability() != "rtl_amr/availability" || topics.HAStatus() != "homeassistant/status" {
		t.Fatal("topics")
	}
	if id, ok := topics.ParseStateTopic("rtl_amr/12345678/state"); !ok || id != 12345678 {
		t.Fatal("parse")
	}
	for _, bad := range []string{"rtl_amr/availability", "rtl_amr/x/state", "other/5/state", "rtl_amr/5/state/x"} {
		if _, ok := topics.ParseStateTopic(bad); ok {
			t.Fatalf("accepted %q", bad)
		}
	}
}

func TestStatePayload(t *testing.T) {
	t.Parallel()
	m := config.Meter{ID: 1, Type: "electric", Unit: "kWh", Multiplier: 1}
	at := time.Date(2026, 1, 2, 3, 4, 5, 0, time.FixedZone("x", 3600))
	got := string(StatePayload(pipeline.Update{Meter: m, Raw: 42, Total: 42, Rate: 1500.5, HasRate: true, At: at}))
	want := `{"total":42,"raw":42,"rate":1500.5,"rate_unit":"W","unit":"kWh","last_seen":"2026-01-02T02:04:05Z"}`
	if got != want {
		t.Fatalf("\n got %s\nwant %s", got, want)
	}
	if got := string(StatePayload(pipeline.Update{Meter: m, Raw: 1, Total: 1, At: at})); bytes.Contains([]byte(got), []byte("rate")) {
		t.Fatalf("rate should be omitted: %s", got)
	}
	if total, ok := ParseState([]byte(want)); !ok || total != 42 {
		t.Fatal("ParseState")
	}
	for _, bad := range []string{``, `{}`, `nope`, `{"total":-1}`} {
		if _, ok := ParseState([]byte(bad)); ok {
			t.Fatalf("accepted %q", bad)
		}
	}
}

func TestGuard(t *testing.T) {
	t.Parallel()
	g := NewGuard()
	if !g.Allow(1, 0) || !g.Allow(1, 100) {
		t.Fatal("empty guard must allow")
	}
	if !g.Seed(1, 500) || g.Seed(1, 400) {
		t.Fatal("seed must only raise")
	}
	if g.Allow(1, 499.9) || !g.Allow(1, 500) || !g.Allow(1, 501) {
		t.Fatal("floor not enforced")
	}
	g.Observe(1, 600)
	if g.Allow(1, 550) {
		t.Fatal("observe must raise floor")
	}
	if !g.Allow(2, 1) {
		t.Fatal("meters independent")
	}
}

func TestTemplateFallbackIsNone(t *testing.T) {
	t.Parallel()
	for _, d := range Discovery(topics, config.Meter{ID: 1, Name: "x", Type: "electric", Multiplier: 1, Unit: "kWh"}) {
		if bytes.Contains(d.Payload, []byte("'unknown'")) {
			t.Fatalf("%s uses 'unknown' fallback", d.Topic)
		}
	}
	got := Discovery(topics, config.Meter{ID: 1, Name: "x", Type: "electric", Multiplier: 1, Unit: "kWh"})[1].Payload
	if !bytes.Contains(got, []byte("else None }}")) {
		t.Fatalf("power template: %s", got)
	}
}

func TestSeedGate(t *testing.T) {
	t.Parallel()
	g := newSeedGate([]config.Meter{{ID: 1}, {ID: 2}})
	signalled := func() bool {
		select {
		case <-g.All():
			return true
		default:
			return false
		}
	}
	g.Seen(1)
	g.Seen(1)
	g.Seen(99) // unknown meters ignored
	if g.IsOpen() || signalled() {
		t.Fatal("meter 2 not seen yet")
	}
	g.Seen(2)
	g.Seen(2) // repeats must not panic
	if !signalled() || g.IsOpen() {
		t.Fatal("all seen must signal without opening the gate")
	}
	g.Open()
	if !g.IsOpen() {
		t.Fatal("open")
	}
}

func TestGuardResetAllowsLower(t *testing.T) {
	t.Parallel()
	g := NewGuard()
	g.Seed(1, 1000)
	g.Reset(1, 10)
	if !g.Allow(1, 10) || g.Allow(1, 9) {
		t.Fatal("reset")
	}
}

func TestGuardRebasedIgnoresSeed(t *testing.T) {
	t.Parallel()
	g := NewGuard()
	g.Seed(1, 1000)
	g.Reset(1, 5)
	if g.Seed(1, 1000) || !g.Allow(1, 5) {
		t.Fatal("old retained total must not raise a rebased floor")
	}
	g.Observe(1, 6)
	if g.Allow(1, 5) {
		t.Fatal("observe must raise a rebased floor")
	}
}

// haUnits is Home Assistant's allowed units per device class.
var haUnits = map[string][]string{
	"volume_flow_rate": {"m³/h", "m³/min", "m³/s", "ft³/min", "L/h", "L/min", "L/s", "gal/h", "gal/min", "gal/d", "mL/s"},
	"gas":              {"CCF", "ft³", "m³", "L", "MCF"},
	"water":            {"CCF", "ft³", "m³", "gal", "L", "MCF"},
	"energy":           {"kWh"},
	"power":            {"W"},
}

func discoveryConfigs(t *testing.T, typ, unit string) map[string]map[string]any {
	t.Helper()
	out := map[string]map[string]any{}
	for _, d := range Discovery(topics, config.Meter{ID: 1, Name: "x", Type: typ, Multiplier: 1, Unit: unit}) {
		var c map[string]any
		if err := json.Unmarshal(d.Payload, &c); err != nil {
			t.Fatal(err)
		}
		out[c["name"].(string)] = c
	}
	return out
}

func TestDiscoveryUnitsAllowedByHA(t *testing.T) {
	t.Parallel()
	units := map[string][]string{
		"electric": {"kWh"},
		"gas":      {"CCF", "MCF", "ft³", "m³"},
		"water":    {"CCF", "MCF", "ft³", "m³", "gal", "L"},
	}
	for typ, us := range units {
		for _, u := range us {
			for name, c := range discoveryConfigs(t, typ, u) {
				got, ok := c["unit_of_measurement"].(string)
				if !ok {
					continue
				}
				class, _ := c["device_class"].(string)
				if !slices.Contains(haUnits[class], got) {
					t.Errorf("%s %s %s: unit %q not allowed for device_class %q", typ, u, name, got, class)
				}
			}
		}
	}
}

func TestFlowTemplates(t *testing.T) {
	t.Parallel()
	const tail = " | round(4) if value_json.rate is defined else None }}"
	const same = "{{ value_json.rate if value_json.rate is defined else None }}"
	for _, tc := range []struct{ typ, unit, wantUnit, wantTmpl string }{
		{"gas", "CCF", "ft³/min", "{{ (value_json.rate / 60)" + tail},
		{"gas", "m³", "ft³/min", "{{ (value_json.rate / 60)" + tail},
		{"water", "ft³", "ft³/min", "{{ (value_json.rate / 60)" + tail},
		{"water", "CCF", "ft³/min", "{{ (value_json.rate * 100 / 60)" + tail},
		{"water", "MCF", "ft³/min", "{{ (value_json.rate * 1000 / 60)" + tail},
		{"water", "gal", "gal/h", same},
		{"water", "L", "L/h", same},
		{"water", "m³", "m³/h", same},
	} {
		f := discoveryConfigs(t, tc.typ, tc.unit)["Flow"]
		if f["unit_of_measurement"] != tc.wantUnit || f["value_template"] != tc.wantTmpl {
			t.Errorf("%s %s: %v %v", tc.typ, tc.unit, f["unit_of_measurement"], f["value_template"])
		}
	}
}

func TestTotalPrecision(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]map[string]any{
		"gas":   discoveryConfigs(t, "gas", "CCF")["Gas"],
		"water": discoveryConfigs(t, "water", "gal")["Water"],
	} {
		if c["suggested_display_precision"] != 2.0 {
			t.Errorf("%s: %v", name, c["suggested_display_precision"])
		}
	}
}
