// Package sdr supervises the rtl_tcp child process and watches for IQ silence.
package sdr

import (
	"bufio"
	"context"
	"io"
	"log/slog"
	"os/exec"
	"sync/atomic"
	"syscall"
	"time"
)

// Supervisor runs a command and restarts it when it exits or Restart is called.
type Supervisor struct {
	Log        *slog.Logger
	Path       string
	Args       []string
	MinBackoff time.Duration
	MaxBackoff time.Duration

	restart chan struct{}
	starts  atomic.Int64
}

// NewSupervisor builds a Supervisor for rtl_tcp.
func NewSupervisor(log *slog.Logger, path string, args ...string) *Supervisor {
	return &Supervisor{Log: log, Path: path, Args: args, MinBackoff: time.Second, MaxBackoff: 30 * time.Second, restart: make(chan struct{}, 1)}
}

// Starts returns how many times the process has been launched.
func (s *Supervisor) Starts() int64 { return s.starts.Load() }

// Restart asks the supervisor to kill and relaunch the process (non-blocking).
func (s *Supervisor) Restart() {
	select {
	case s.restart <- struct{}{}:
	default:
	}
}

// Run blocks until ctx ends.
func (s *Supervisor) Run(ctx context.Context) {
	backoff := s.MinBackoff
	for ctx.Err() == nil {
		began := time.Now()
		s.runOnce(ctx)
		if ctx.Err() != nil {
			return
		}
		if time.Since(began) > 30*time.Second {
			backoff = s.MinBackoff
		}
		s.Log.Warn("process exited, restarting", "path", s.Path, "in", backoff)
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, s.MaxBackoff)
	}
}

func (s *Supervisor) runOnce(ctx context.Context) {
	cctx, cancel := context.WithCancel(ctx)
	defer cancel()
	cmd := exec.CommandContext(cctx, s.Path, s.Args...)
	cmd.Cancel = func() error { return cmd.Process.Signal(syscall.SIGTERM) }
	cmd.WaitDelay = 3 * time.Second
	pr, pw := io.Pipe()
	cmd.Stdout, cmd.Stderr = pw, pw
	go func() {
		sc := bufio.NewScanner(pr)
		for sc.Scan() {
			s.Log.Info("rtl_tcp", "out", sc.Text())
		}
	}()
	defer pw.Close()

	// Discard a stale restart request (e.g. watchdog fired while we were
	// backing off) so a fresh process is not killed immediately.
	select {
	case <-s.restart:
	default:
	}
	if err := cmd.Start(); err != nil {
		s.Log.Error("start failed", "path", s.Path, "err", err)
		return
	}
	s.starts.Add(1)
	s.Log.Info("process started", "path", s.Path, "args", s.Args, "pid", cmd.Process.Pid)
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	select {
	case err := <-done:
		s.Log.Warn("process exited", "err", err)
	case <-s.restart:
		s.Log.Warn("restart requested")
		cancel()
		if err := <-done; err != nil {
			s.Log.Debug("process stopped", "err", err)
		}
	case <-ctx.Done():
		if err := <-done; err != nil {
			s.Log.Debug("process stopped", "err", err)
		}
	}
}

// Watch calls onSilence when last() is older than timeout. After firing it
// waits a further full timeout before firing again.
func Watch(ctx context.Context, log *slog.Logger, interval, timeout time.Duration, last func() time.Time, onSilence func()) {
	t := time.NewTicker(interval)
	defer t.Stop()
	started := time.Now()
	var firedAt time.Time
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-t.C:
			ref := last()
			for _, c := range []time.Time{started, firedAt} {
				if c.After(ref) {
					ref = c
				}
			}
			if now.Sub(ref) >= timeout {
				log.Warn("no IQ data, restarting rtl_tcp", "silent_for", now.Sub(ref).Round(time.Second))
				firedAt = now
				onSilence()
			}
		}
	}
}
