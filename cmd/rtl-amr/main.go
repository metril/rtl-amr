// Command rtl-amr decodes Itron ERT SCM meter broadcasts from an RTL-SDR and
// publishes them to Home Assistant (MQTT) and VictoriaMetrics, while sharing
// the dongle through an rtl_tcp-compatible fan-out.
package main

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"syscall"
	"time"

	"github.com/metril/rtl-amr/internal/config"
	"github.com/metril/rtl-amr/internal/decode"
	"github.com/metril/rtl-amr/internal/mqtt"
	"github.com/metril/rtl-amr/internal/mux"
	"github.com/metril/rtl-amr/internal/pipeline"
	"github.com/metril/rtl-amr/internal/sdr"
	"github.com/metril/rtl-amr/internal/vm"
)

var version = "dev"

func main() {
	if len(os.Args) > 1 {
		switch os.Args[1] {
		case "healthcheck":
			os.Exit(healthcheck())
		case "version":
			fmt.Println(version)
			return
		default:
			fmt.Fprintln(os.Stderr, "usage: rtl-amr [healthcheck|version]")
			os.Exit(2)
		}
	}
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "rtl-amr:", err)
		os.Exit(1)
	}
}

func healthcheck() int {
	file := os.Getenv("HEARTBEAT_FILE")
	if file == "" {
		file = "/tmp/rtl-amr.heartbeat"
	}
	st, err := os.Stat(file)
	if err != nil || time.Since(st.ModTime()) > 90*time.Second {
		fmt.Fprintln(os.Stderr, "unhealthy: heartbeat missing or stale")
		return 1
	}
	return 0
}

func run() error {
	cfg, err := config.Load(os.Getenv)
	if err != nil {
		return err
	}
	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: cfg.LogLevel}))
	slog.SetDefault(log)
	host, _ := os.Hostname()
	if host == "" {
		host = "unknown"
	}

	ids := make([]uint32, len(cfg.Meters))
	for i, m := range cfg.Meters {
		ids[i] = m.ID
	}
	dec, err := decode.New(cfg.SymbolLength, ids)
	if err != nil {
		return err
	}
	log.Info("starting", "version", version, "meters", len(cfg.Meters), "sample_rate", dec.SampleRate(), "center_freq", cfg.CenterFreq)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	var wg sync.WaitGroup
	go1 := func(f func()) { wg.Add(1); go func() { defer wg.Done(); f() }() }

	// rtl_tcp supervisor + mux.
	upstream := net.JoinHostPort("127.0.0.1", strconv.Itoa(cfg.UpstreamPort))
	sup := sdr.NewSupervisor(log, cfg.RTLTCPPath, "-a", "127.0.0.1", "-p", strconv.Itoa(cfg.UpstreamPort), "-d", strconv.Itoa(cfg.RTLDevice))
	mx := mux.New(log, 256)
	if _, err := mx.Listen(cfg.MuxListen); err != nil {
		return fmt.Errorf("mux listen: %w", err)
	}
	init := initCommands(cfg, dec)
	go1(func() { sup.Run(ctx) })
	go1(func() { mx.RunUpstream(ctx, upstream, init) })
	go1(func() { mx.Serve(ctx) })
	go1(func() {
		sdr.Watch(ctx, log, 10*time.Second, cfg.SDRSilenceTimeout, mx.LastData, sup.Restart)
	})

	// Sinks.
	seedCh := make(chan seed, 16)
	var sinks []func(pipeline.Update)
	if cfg.MQTT.Host != "" {
		mc := mqtt.New(log, cfg.MQTT, cfg.Meters, host, func(id uint32, total float64) {
			select {
			case seedCh <- seed{id, total}:
			default:
			}
		})
		go1(func() {
			if err := mc.Run(ctx); err != nil {
				log.Error("mqtt stopped", "err", err)
			}
		})
		sinks = append(sinks, mc.Submit)
	} else {
		log.Warn("MQTT_HOST not set, MQTT disabled")
	}
	if cfg.VM.URL != "" {
		vw := vm.NewWriter(log, cfg.VM.URL, cfg.VM.User, cfg.VM.Password, host)
		go1(func() { vw.Run(ctx) })
		sinks = append(sinks, vw.Submit)
	} else {
		log.Warn("VM_URL not set, VictoriaMetrics disabled")
	}

	// Decoder.
	iq, unsub := mx.Subscribe(true)
	defer unsub()
	readings := make(chan decode.Reading, 64)
	go1(func() { dec.Run(ctx, iq, readings) })

	// Heartbeat: touched only while IQ data is flowing.
	go1(func() { heartbeat(ctx, cfg.HeartbeatFile, mx.LastData) })

	// Pipeline loop (single owner of state).
	pl := pipeline.New(log, cfg.Meters)
	pl.SilenceAfter = cfg.MeterSilenceWarn
	emit := func(u pipeline.Update) {
		log.Debug("update", "meter", u.Meter.ID, "kind", u.Kind, "total", u.Total, "rate", u.Rate)
		if u.Kind == pipeline.KindReading {
			log.Info("reading", "meter", u.Meter.ID, "name", u.Meter.Name, "raw", u.Raw, "total", u.Total, "rate", u.Rate, "has_rate", u.HasRate)
		}
		for _, s := range sinks {
			s(u)
		}
	}
	lastHeard := map[uint32]time.Time{}
	started := time.Now()
	warned := map[uint32]bool{}
	tick := time.NewTicker(10 * time.Second)
	defer tick.Stop()
loop:
	for {
		select {
		case <-ctx.Done():
			break loop
		case s := <-seedCh:
			pl.Seed(s.id, s.total)
		case r := <-readings:
			lastHeard[r.ID] = r.At
			warned[r.ID] = false
			if u, ok := pl.Handle(r.ID, r.Raw, r.At); ok {
				emit(u)
			}
		case now := <-tick.C:
			for _, u := range pl.Tick(now) {
				emit(u)
			}
			for _, m := range cfg.Meters {
				ref, ok := lastHeard[m.ID]
				if !ok {
					ref = started
				}
				if now.Sub(ref) >= cfg.MeterSilenceWarn && !warned[m.ID] {
					warned[m.ID] = true
					log.Warn("no packets from meter", "meter", m.ID, "name", m.Name, "silent_for", now.Sub(ref).Round(time.Minute))
				}
			}
		}
	}
	log.Info("shutting down")
	stop()
	wg.Wait()
	return nil
}

type seed struct {
	id    uint32
	total float64
}

// initCommands are the owner commands re-sent on every upstream connect.
func initCommands(cfg *config.Config, dec *decode.Decoder) []mux.Command {
	cmds := []mux.Command{
		{Op: mux.CmdSampleRate, Arg: dec.SampleRate()},
		{Op: mux.CmdCenterFreq, Arg: cfg.CenterFreq},
		{Op: mux.CmdPPM, Arg: uint32(cfg.PPM)},
		{Op: mux.CmdAGC, Arg: b2u(cfg.AGC)},
	}
	if cfg.GainAuto {
		return append(cmds, mux.Command{Op: mux.CmdGainMode, Arg: 0})
	}
	return append(cmds, mux.Command{Op: mux.CmdGainMode, Arg: 1}, mux.Command{Op: mux.CmdGain, Arg: cfg.GainTenthsDB})
}

func b2u(b bool) uint32 {
	if b {
		return 1
	}
	return 0
}

func heartbeat(ctx context.Context, file string, last func() time.Time) {
	t := time.NewTicker(15 * time.Second)
	defer t.Stop()
	for {
		if time.Since(last()) < 60*time.Second {
			now := time.Now()
			if err := os.WriteFile(file, []byte(now.Format(time.RFC3339)), 0o644); err == nil {
				_ = os.Chtimes(file, now, now)
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}
