package vm

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/metril/rtl-amr/internal/config"
	"github.com/metril/rtl-amr/internal/pipeline"
)

var meter = config.Meter{ID: 12345678, Name: "Main House", Type: "electric", Multiplier: 1, Unit: "kWh"}

func upd(raw uint32, rate bool) pipeline.Update {
	return pipeline.Update{Meter: meter, Raw: raw, Total: float64(raw), Rate: 1234.5, HasRate: rate, At: time.Unix(1, 1), Now: time.Unix(1700000000, 42)}
}

func TestLine(t *testing.T) {
	t.Parallel()
	got := Line(upd(100, true), "pi,4")
	want := `rtl_amr,meter_id=12345678,name=Main\ House,type=electric,host=pi\,4 total=100,raw=100i,rate=1234.5 1700000000000000042`
	if got != want {
		t.Fatalf("\n got %s\nwant %s", got, want)
	}
	if got := Line(upd(100, false), "h"); strings.Contains(got, "rate=") {
		t.Fatal("rate should be omitted")
	}
	u := upd(1, true)
	u.Kind = pipeline.KindSeen
	if Line(u, "h") != "" {
		t.Fatal("seen must not be written")
	}
}

func TestRetryAndAuth(t *testing.T) {
	t.Parallel()
	var calls atomic.Int32
	var mu sync.Mutex
	var bodies []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		u, p, ok := r.BasicAuth()
		if r.URL.Path != "/write" || !ok || u != "vmu" || p != "vmp" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		b, _ := io.ReadAll(r.Body)
		if calls.Add(1) <= 2 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		mu.Lock()
		bodies = append(bodies, string(b))
		mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()

	w := NewWriter(slog.New(slog.NewTextHandler(io.Discard, nil)), srv.URL, "vmu", "vmp", "h")
	w.MinBackoff, w.MaxBackoff = time.Millisecond, 5*time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go w.Run(ctx)
	w.Submit(upd(1, false))
	w.Submit(upd(2, false))

	deadline := time.Now().Add(10 * time.Second)
	for {
		mu.Lock()
		n := len(bodies)
		mu.Unlock()
		if n > 0 && w.Pending() == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("not delivered; calls=%d pending=%d", calls.Load(), w.Pending())
		}
		time.Sleep(5 * time.Millisecond)
	}
	mu.Lock()
	defer mu.Unlock()
	all := strings.Join(bodies, "")
	if strings.Count(all, "rtl_amr,") != 2 || calls.Load() < 3 {
		t.Fatalf("calls=%d body=%q", calls.Load(), all)
	}
}

func TestBufferBounded(t *testing.T) {
	t.Parallel()
	w := NewWriter(slog.New(slog.NewTextHandler(io.Discard, nil)), "http://127.0.0.1:1", "", "", "h")
	w.MaxBuffer = 3
	for i := uint32(0); i < 10; i++ {
		w.Submit(upd(i, false))
	}
	if w.Pending() != 3 {
		t.Fatalf("pending=%d", w.Pending())
	}
}

func TestPermanent4xxDropped(t *testing.T) {
	t.Parallel()
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusBadRequest)
	}))
	defer srv.Close()
	w := NewWriter(slog.New(slog.NewTextHandler(io.Discard, nil)), srv.URL, "", "", "h")
	w.MinBackoff, w.MaxBackoff = time.Millisecond, time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go w.Run(ctx)
	w.Submit(upd(1, false))
	deadline := time.Now().Add(5 * time.Second)
	for w.Pending() != 0 {
		if time.Now().After(deadline) {
			t.Fatal("400 batch not dropped")
		}
		time.Sleep(2 * time.Millisecond)
	}
	time.Sleep(30 * time.Millisecond)
	if calls.Load() != 1 {
		t.Fatalf("retried a permanent failure: %d calls", calls.Load())
	}
}

func TestDropAfterTrimKeepsNewest(t *testing.T) {
	t.Parallel()
	w := NewWriter(slog.New(slog.NewTextHandler(io.Discard, nil)), "http://x", "", "", "h")
	w.MaxBuffer = 4
	for i := uint32(0); i < 4; i++ {
		w.Submit(upd(i, false))
	}
	lines, seq := w.take(3) // in flight: 0,1,2
	w.Submit(upd(4, false)) // trims 0
	w.Submit(upd(5, false)) // trims 1
	w.drop(seq, len(lines)) // only 2 of the batch remain; 3,4,5 must survive
	if w.Pending() != 3 {
		t.Fatalf("pending=%d want 3", w.Pending())
	}
	rest, _ := w.take(10)
	if !strings.Contains(rest[0], "raw=3i") || !strings.Contains(rest[2], "raw=5i") {
		t.Fatalf("wrong lines survived: %v", rest)
	}
}

func TestFinalFlushOnShutdown(t *testing.T) {
	t.Parallel()
	got := make(chan string, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		got <- string(b)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()
	w := NewWriter(slog.New(slog.NewTextHandler(io.Discard, nil)), srv.URL, "", "", "h")
	w.Submit(upd(7, false))
	ctx, cancel := context.WithCancel(context.Background())
	cancel() // already shut down: Run must still flush
	w.Run(ctx)
	select {
	case b := <-got:
		if !strings.Contains(b, "raw=7i") {
			t.Fatal(b)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no final flush")
	}
}
