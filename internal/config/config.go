// Package config loads and validates rtl-amr configuration from environment variables.
package config

import (
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// MaxMeters is the highest METER_n index scanned.
const MaxMeters = 32

// Meter is a configured ERT SCM meter.
type Meter struct {
	ID         uint32
	Name       string
	Type       string // electric | gas | water
	Multiplier float64
	Unit       string
	MaxDelta   uint32 // max plausible raw-count jump between consecutive readings
}

// MQTT holds broker settings. Host empty disables MQTT.
type MQTT struct {
	Host            string
	Port            int
	TLS             bool
	Insecure        bool
	User, Password  string
	CAFile          string
	TopicPrefix     string
	DiscoveryPrefix string
}

// VM holds VictoriaMetrics settings. URL empty disables it.
type VM struct {
	URL, User, Password string
}

// Config is the full runtime configuration.
type Config struct {
	Meters []Meter
	MQTT   MQTT
	VM     VM

	CenterFreq   uint32
	GainAuto     bool
	GainTenthsDB uint32
	PPM          int32
	AGC          bool
	RTLDevice    int
	UpstreamPort int
	RTLTCPPath   string
	SymbolLength int
	MuxListen    string

	SDRSilenceTimeout time.Duration
	MeterSilenceWarn  time.Duration
	HeartbeatFile     string
	LogLevel          slog.Level
}

var validSymbolLengths = map[int]bool{8: true, 32: true, 40: true, 48: true, 56: true, 64: true, 72: true, 80: true, 88: true, 96: true}

type loader struct {
	get  func(string) string
	errs []error
}

func (l *loader) errf(format string, a ...any) { l.errs = append(l.errs, fmt.Errorf(format, a...)) }

func (l *loader) str(k, def string) string {
	if v := strings.TrimSpace(l.get(k)); v != "" {
		return v
	}
	return def
}

func (l *loader) intv(k string, def, lo, hi int) int {
	s := l.str(k, "")
	if s == "" {
		return def
	}
	n, err := strconv.Atoi(s)
	if err != nil || n < lo || n > hi {
		l.errf("%s=%q: want integer in [%d,%d]", k, s, lo, hi)
		return def
	}
	return n
}

func (l *loader) boolv(k string, def bool) bool {
	s := l.str(k, "")
	if s == "" {
		return def
	}
	b, err := strconv.ParseBool(s)
	if err != nil {
		l.errf("%s=%q: want boolean", k, s)
		return def
	}
	return b
}

func (l *loader) dur(k string, def time.Duration) time.Duration {
	s := l.str(k, "")
	if s == "" {
		return def
	}
	d, err := time.ParseDuration(s)
	if err != nil || d <= 0 {
		l.errf("%s=%q: want positive duration like 2m", k, s)
		return def
	}
	return d
}

// Load parses configuration using getenv (os.Getenv in production). All
// problems are reported together.
func Load(getenv func(string) string) (*Config, error) {
	l := &loader{get: getenv}
	c := &Config{}

	c.CenterFreq = uint32(l.intv("CENTER_FREQ", 912600155, 1, math.MaxInt32))
	c.PPM = int32(l.intv("PPM", 0, -1000, 1000))
	c.AGC = l.boolv("RTL_AGC", false)
	c.RTLDevice = l.intv("RTL_DEVICE", 0, 0, 255)
	c.UpstreamPort = l.intv("RTL_TCP_UPSTREAM_PORT", 1235, 1, 65535)
	c.RTLTCPPath = l.str("RTL_TCP_PATH", "rtl_tcp")
	c.SymbolLength = l.intv("RTLAMR_SYMBOLLENGTH", 32, 1, 1000)
	if !validSymbolLengths[c.SymbolLength] {
		l.errf("RTLAMR_SYMBOLLENGTH=%d: must be one of 8,32,40,48,56,64,72,80,88,96", c.SymbolLength)
	}
	c.MuxListen = l.str("MUX_LISTEN", ":1234")
	c.SDRSilenceTimeout = l.dur("SDR_SILENCE_TIMEOUT", 2*time.Minute)
	c.MeterSilenceWarn = l.dur("METER_SILENCE_WARN", 30*time.Minute)
	c.HeartbeatFile = l.str("HEARTBEAT_FILE", "/tmp/rtl-amr.heartbeat")

	switch g := strings.ToLower(l.str("GAIN", "auto")); g {
	case "auto":
		c.GainAuto = true
	default:
		db, err := strconv.ParseFloat(g, 64)
		if err != nil || db < 0 || db > 100 {
			l.errf("GAIN=%q: want \"auto\" or dB value like 40.2", g)
		} else {
			c.GainTenthsDB = uint32(math.Round(db * 10))
		}
	}

	lvl := strings.ToLower(l.str("LOG_LEVEL", "info"))
	if err := c.LogLevel.UnmarshalText([]byte(lvl)); err != nil {
		l.errf("LOG_LEVEL=%q: want debug|info|warn|error", lvl)
	}

	c.MQTT = MQTT{
		Host:            l.str("MQTT_HOST", ""),
		Port:            l.intv("MQTT_PORT", 8883, 1, 65535),
		TLS:             l.boolv("MQTT_TLS", true),
		Insecure:        l.boolv("MQTT_TLS_INSECURE", false),
		User:            l.str("MQTT_USER", ""),
		Password:        l.get("MQTT_PASSWORD"),
		CAFile:          l.str("MQTT_CA_FILE", ""),
		TopicPrefix:     strings.Trim(l.str("MQTT_TOPIC_PREFIX", "rtl_amr"), "/"),
		DiscoveryPrefix: strings.Trim(l.str("MQTT_DISCOVERY_PREFIX", "homeassistant"), "/"),
	}
	if c.MQTT.TopicPrefix == "" || strings.ContainsAny(c.MQTT.TopicPrefix, "#+") {
		l.errf("MQTT_TOPIC_PREFIX invalid")
	}

	c.VM = VM{URL: strings.TrimRight(l.str("VM_URL", ""), "/"), User: l.str("VM_USER", ""), Password: l.get("VM_PASSWORD")}
	if c.VM.URL != "" {
		u, err := url.Parse(c.VM.URL)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			l.errf("VM_URL=%q: want http(s)://host[:port][/path]", c.VM.URL)
		}
	}

	c.Meters = l.meters()
	if len(c.Meters) == 0 {
		l.errf("no meters configured: set METER_1_ID (and optionally METER_1_NAME/TYPE/MULTIPLIER/UNIT)")
	}
	if len(l.errs) > 0 {
		return nil, fmt.Errorf("invalid configuration: %w", errors.Join(l.errs...))
	}
	return c, nil
}

// units maps each meter type's accepted spellings (lower case) to the one Home
// Assistant expects.
var units = map[string]map[string]string{
	"electric": {"kwh": "kWh"},
	"gas":      {"ccf": "CCF", "mcf": "MCF", "ft³": "ft³", "ft3": "ft³", "cf": "ft³", "m³": "m³", "m3": "m³"},
	"water":    {"ccf": "CCF", "mcf": "MCF", "ft³": "ft³", "ft3": "ft³", "cf": "ft³", "m³": "m³", "m3": "m³", "gal": "gal", "l": "L"},
}

var meterFields = []string{"ID", "NAME", "TYPE", "MULTIPLIER", "UNIT", "MAX_DELTA"}

func (l *loader) meters() []Meter {
	var out []Meter
	seen := map[uint32]bool{}
	for n := 1; n <= MaxMeters; n++ {
		key := func(f string) string { return "METER_" + strconv.Itoa(n) + "_" + f }
		idStr := l.str(key("ID"), "")
		if idStr == "" {
			for _, f := range meterFields[1:] {
				if l.str(key(f), "") != "" {
					l.errf("%s set but %s is missing", key(f), key("ID"))
				}
			}
			continue
		}
		id64, err := strconv.ParseUint(idStr, 10, 32)
		if err != nil || id64 == 0 {
			l.errf("%s=%q: want non-zero unsigned 32-bit integer", key("ID"), idStr)
			continue
		}
		m := Meter{ID: uint32(id64)}
		if seen[m.ID] {
			l.errf("%s=%d: duplicate meter id", key("ID"), m.ID)
		}
		seen[m.ID] = true
		m.Type = strings.ToLower(l.str(key("TYPE"), "electric"))
		var defMult, defDelta = 1.0, 100
		var defUnit string
		switch m.Type {
		case "electric":
			defUnit = "kWh"
		case "gas":
			defUnit, defMult, defDelta = "CCF", 0.01, 1000
		case "water":
			defUnit, defDelta = "gal", 1000
		default:
			l.errf("%s=%q: want electric|gas|water", key("TYPE"), m.Type)
		}
		m.Name = l.str(key("NAME"), "Meter "+idStr)
		m.Unit = l.str(key("UNIT"), defUnit)
		if defUnit != "" { // unknown types are already reported
			if u, ok := units[m.Type][strings.ToLower(m.Unit)]; ok {
				m.Unit = u
			} else {
				l.errf("%s=%q: unsupported for a %s meter", key("UNIT"), m.Unit, m.Type)
			}
		}
		m.Multiplier = defMult
		if s := l.str(key("MULTIPLIER"), ""); s != "" {
			f, err := strconv.ParseFloat(s, 64)
			if err != nil || f <= 0 || math.IsInf(f, 0) || math.IsNaN(f) {
				l.errf("%s=%q: want positive number", key("MULTIPLIER"), s)
			} else {
				m.Multiplier = f
			}
		}
		m.MaxDelta = uint32(l.intv(key("MAX_DELTA"), defDelta, 1, math.MaxInt32))
		out = append(out, m)
	}
	return out
}
