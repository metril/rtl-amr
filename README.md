# rtl-amr

Lean single-container service for a Raspberry Pi 4 (arm64) with an RTL-SDR. It decodes Itron ERT **SCM** meter
broadcasts (electric/gas/water) and publishes them in real time to **Home Assistant** (MQTT Discovery over TLS)
and **VictoriaMetrics** (Influx line protocol via vmauth). It also exposes an **rtl_tcp-compatible fan-out**
so another program (e.g. the Winnow agent) can share the same dongle.

```
RTL-SDR -> rtl_tcp (127.0.0.1:1235, supervised) -> mux (:1234) -> in-process decoder (rtlamr as a library)
                                                          \-> any rtl_tcp client (read-only)
decoder -> pipeline (dedupe / regression / jump / rate) -> MQTT (HA discovery) + VictoriaMetrics
```

- The decoder uses `github.com/bemasher/rtlamr` as a Go library (SCM only). Sample rate = `RTLAMR_SYMBOLLENGTH * 32768`
  (32 -> 1,048,576 Hz); the mux sets it upstream for you.
- Clients of the mux get the cached 12-byte dongle header then a copy of the IQ stream. Their commands are
  **dropped**; only rtl-amr tunes the dongle. A client that falls behind is disconnected, never the decoder.
- Pipeline: drops duplicates, rejects counter regressions and implausible jumps (accepted only if the same
  value repeats 3 times) and scales by the multiplier. Gas flow (ft³/h) is what was counted in the last 15 min.
  Power (W) and water flow are taken between counter ticks, and between ticks a decaying upper bound
  (at most 1 count / elapsed) is published no more than once per 60 s.
- Monotonic guard: on MQTT connect it subscribes to its own retained state topics and never publishes a total
  lower than the retained one (safe with several receivers).

## Run

```sh
cp .env.example .env   # edit; .env is git-ignored
docker compose up -d
```

The container needs the USB device (`devices: /dev/bus/usb`) and read access to it. The image user is in
group `plugdev`; `group_add: [plugdev]` in `compose.yaml` maps that name. If your host's USB nodes use another
group, put its numeric gid in `group_add`. Rootfs is read-only; only `/tmp` (heartbeat) is writable.
`rtl-amr healthcheck` (Docker HEALTHCHECK) passes while IQ data has flowed in the last minute.
Blacklist the kernel `dvb_usb_rtl28xxu` module on the host so it does not claim the dongle.

## Configuration (environment only)

| Variable | Default | Notes |
|---|---|---|
| `METER_n_ID` | - | n = 1..32, at least one required |
| `METER_n_NAME` | `Meter <id>` | HA device name |
| `METER_n_TYPE` | `electric` | `electric` / `gas` / `water` |
| `METER_n_MULTIPLIER` | 1 (electric), 0.01 (gas) | raw count -> unit |
| `METER_n_UNIT` | kWh / CCF / gal | electric: kWh; gas: CCF, MCF, ft³ (ft3, CF), m³ (m3); water: the gas units, gal, L. Case-insensitive, anything else fails startup |
| `METER_n_MAX_DELTA` | 100 / 1000 / 1000 | max plausible raw-count jump between readings |
| `MQTT_HOST` | empty = disabled | |
| `MQTT_PORT` | 8883 | |
| `MQTT_TLS` / `MQTT_TLS_INSECURE` | true / false | system CAs |
| `MQTT_USER`, `MQTT_PASSWORD` | | |
| `MQTT_CA_FILE` | | extra CA bundle (PEM) |
| `MQTT_TOPIC_PREFIX` | `rtl_amr` | state: `<prefix>/<id>/state`, LWT: `<prefix>/availability` |
| `MQTT_DISCOVERY_PREFIX` | `homeassistant` | |
| `VM_URL`, `VM_USER`, `VM_PASSWORD` | empty = disabled | POSTs to `VM_URL/write` |
| `CENTER_FREQ` | 912600155 | Hz |
| `GAIN` | `auto` | or dB, e.g. `40.2` |
| `PPM` | 0 | frequency correction |
| `RTL_AGC` | false | RTL digital AGC |
| `RTL_DEVICE` | 0 | device index for `rtl_tcp -d` |
| `RTL_TCP_UPSTREAM_PORT` | 1235 | loopback port of the supervised rtl_tcp |
| `RTL_TCP_PATH` | `rtl_tcp` | |
| `RTLAMR_SYMBOLLENGTH` | 32 | 8,32,40,48,56,64,72,80,88,96 |
| `MUX_LISTEN` | `:1234` | |
| `SDR_SILENCE_TIMEOUT` | 2m | no IQ bytes -> restart rtl_tcp |
| `METER_SILENCE_WARN` | 30m | no matching packet -> warn |
| `HEARTBEAT_FILE` | `/tmp/rtl-amr.heartbeat` | |
| `LOG_LEVEL` | info | debug/info/warn/error |

Invalid configuration fails at startup with all errors listed.

Home Assistant entities per meter (one device): electric = Energy (kWh, `total_increasing`), Power (W),
Last seen; gas = Gas (unit from `METER_n_UNIT`, `total_increasing`), Flow (ft³/min), Last seen; water = Water
(unit from `METER_n_UNIT`, `total_increasing`), Flow (gal/h, L/h or m³/h; ft³/min for ft³, CCF and MCF), Last seen.
The state topic and VictoriaMetrics keep the rate per hour (gas: ft³/h).
VictoriaMetrics: measurement `rtl_amr`, tags `meter_id,name,type,host`, fields `total,raw,rate`.

## EMQX ACL (user `rtl-amr`)

| Action | Topic | Retain / QoS |
|---|---|---|
| publish | `homeassistant/sensor/rtl_amr/+/config` | retain, QoS <= 1 |
| publish | `rtl_amr/#` | retain, QoS <= 1 |
| subscribe | `homeassistant/status` | QoS <= 1 |
| subscribe | `rtl_amr/#` | QoS <= 1 |
| deny | everything else | |

## Sharing the dongle with Winnow

On the same Docker network (do not publish 1234): `RTL_TCP_SERVER=rtl-amr:1234`, `RTLAMR_MSGTYPES=scm`,
symbol length 32. Winnow must not rely on setting frequency/rate/gain: those commands are ignored.

## Development

```sh
go build ./... && go vet ./... && go test -race -count=1 ./...
```

Tests need no hardware or network. Update MQTT golden files with `go test ./internal/mqtt -update`.

## Notes

- rtl-amr is proprietary software (see `LICENSE`). It uses the third-party `rtlamr` decoder library (AGPL-3.0).
- Counters are 24-bit; a rollover (16,777,215 -> 0) is detected and the total keeps rising.
- Gas Flow is a 15 min average, 0 when nothing was counted, so it adds up to the Gas total. Gas used while the
  meter is not heard appears at the next reading. Flow is unavailable only after 48 h without messages.
- Water Flow and Power fall towards zero after usage stops but never reach it, because the meter reports only
  whole counts. Totals and costs are unaffected. Treat Power as an average over the last kWh.
