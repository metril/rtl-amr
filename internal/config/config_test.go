package config

import (
	"strings"
	"testing"
	"time"
)

func env(m map[string]string) func(string) string { return func(k string) string { return m[k] } }

func TestDefaults(t *testing.T) {
	t.Parallel()
	c, err := Load(env(map[string]string{
		"METER_1_ID": "12345678", "METER_1_NAME": "House",
		"METER_2_ID": "87654321", "METER_2_TYPE": "gas",
	}))
	if err != nil {
		t.Fatal(err)
	}
	if c.CenterFreq != 912600155 || c.SymbolLength != 32 || c.MuxListen != ":1234" || c.UpstreamPort != 1235 || !c.GainAuto {
		t.Fatalf("bad defaults: %+v", c)
	}
	if c.MQTT.Port != 8883 || !c.MQTT.TLS || c.MQTT.Insecure || c.MQTT.TopicPrefix != "rtl_amr" || c.MQTT.DiscoveryPrefix != "homeassistant" {
		t.Fatalf("bad mqtt defaults: %+v", c.MQTT)
	}
	if c.SDRSilenceTimeout != 2*time.Minute || c.MeterSilenceWarn != 30*time.Minute {
		t.Fatalf("bad timeouts")
	}
	e, g := c.Meters[0], c.Meters[1]
	if e.Type != "electric" || e.Multiplier != 1 || e.Unit != "kWh" || e.Name != "House" {
		t.Fatalf("electric: %+v", e)
	}
	if g.Type != "gas" || g.Multiplier != 0.01 || g.Unit != "CCF" || g.Name != "Meter 87654321" {
		t.Fatalf("gas: %+v", g)
	}
}

func TestGain(t *testing.T) {
	t.Parallel()
	c, err := Load(env(map[string]string{"METER_1_ID": "1", "GAIN": "40.2"}))
	if err != nil || c.GainAuto || c.GainTenthsDB != 402 {
		t.Fatalf("%v %+v", err, c)
	}
}

func TestInvalid(t *testing.T) {
	t.Parallel()
	cases := map[string]map[string]string{
		"no meters":      {},
		"bad id":         {"METER_1_ID": "abc"},
		"dup id":         {"METER_1_ID": "5", "METER_2_ID": "5"},
		"bad type":       {"METER_1_ID": "5", "METER_1_TYPE": "steam"},
		"bad mult":       {"METER_1_ID": "5", "METER_1_MULTIPLIER": "-1"},
		"orphan field":   {"METER_1_ID": "5", "METER_3_NAME": "x"},
		"bad symbol":     {"METER_1_ID": "5", "RTLAMR_SYMBOLLENGTH": "33"},
		"bad port":       {"METER_1_ID": "5", "MQTT_PORT": "99999"},
		"bad gain":       {"METER_1_ID": "5", "GAIN": "loud"},
		"bad vm url":     {"METER_1_ID": "5", "VM_URL": "ftp://x"},
		"bad level":      {"METER_1_ID": "5", "LOG_LEVEL": "chatty"},
		"bad duration":   {"METER_1_ID": "5", "SDR_SILENCE_TIMEOUT": "soon"},
		"bad tls bool":   {"METER_1_ID": "5", "MQTT_TLS_INSECURE": "maybe"},
		"bad topic pref": {"METER_1_ID": "5", "MQTT_TOPIC_PREFIX": "a/#"},
	}
	for name, m := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			if _, err := Load(env(m)); err == nil {
				t.Fatal("expected error")
			}
		})
	}
}

func TestErrorsAggregated(t *testing.T) {
	t.Parallel()
	_, err := Load(env(map[string]string{"METER_1_ID": "x", "MQTT_PORT": "0"}))
	if err == nil || !strings.Contains(err.Error(), "METER_1_ID") || !strings.Contains(err.Error(), "MQTT_PORT") {
		t.Fatalf("got %v", err)
	}
}
