package sdr

import (
	"context"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func quiet() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func TestSupervisorRestart(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	marker := filepath.Join(dir, "starts")
	s := NewSupervisor(quiet(), "/bin/sh", "-c", "echo x >> "+marker+"; exec sleep 30")
	s.MinBackoff, s.MaxBackoff = 10*time.Millisecond, 20*time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { s.Run(ctx); close(done) }()

	wait := func(n int64) {
		deadline := time.Now().Add(10 * time.Second)
		for s.Starts() < n {
			if time.Now().After(deadline) {
				t.Fatalf("starts=%d want %d", s.Starts(), n)
			}
			time.Sleep(5 * time.Millisecond)
		}
	}
	wait(1)
	s.Restart()
	wait(2)
	cancel()
	<-done
	b, _ := os.ReadFile(marker)
	if got := strings.Count(string(b), "x"); got < 2 {
		t.Fatalf("marker lines=%d", got)
	}
}

func TestSupervisorRestartsOnExit(t *testing.T) {
	t.Parallel()
	s := NewSupervisor(quiet(), "/bin/sh", "-c", "exit 1")
	s.MinBackoff, s.MaxBackoff = time.Millisecond, 2*time.Millisecond
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	go s.Run(ctx)
	for s.Starts() < 3 {
		if ctx.Err() != nil {
			t.Fatal("did not restart")
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func TestWatch(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var fired atomic.Int32
	go Watch(ctx, quiet(), 5*time.Millisecond, 30*time.Millisecond, func() time.Time { return time.Time{} }, func() { fired.Add(1) })
	deadline := time.Now().Add(5 * time.Second)
	for fired.Load() < 2 {
		if time.Now().After(deadline) {
			t.Fatal("watchdog never fired twice")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestWatchQuietWhenFresh(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	var fired atomic.Int32
	Watch(ctx, quiet(), 5*time.Millisecond, time.Hour, time.Now, func() { fired.Add(1) })
	if fired.Load() != 0 {
		t.Fatal("fired unexpectedly")
	}
}

func TestStaleRestartDrained(t *testing.T) {
	t.Parallel()
	s := NewSupervisor(quiet(), "/bin/sh", "-c", "exec sleep 30")
	s.Restart() // queued before the process exists
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go s.Run(ctx)
	for s.Starts() < 1 {
		time.Sleep(2 * time.Millisecond)
	}
	time.Sleep(300 * time.Millisecond)
	if s.Starts() != 1 {
		t.Fatalf("stale restart killed fresh process: starts=%d", s.Starts())
	}
}
