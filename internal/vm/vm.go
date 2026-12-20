// Package vm writes readings to VictoriaMetrics using the Influx line protocol.
package vm

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/metril/rtl-amr/internal/pipeline"
)

var tagEscaper = strings.NewReplacer(",", `\,`, " ", `\ `, "=", `\=`)

// Line formats one reading as an Influx line. Returns "" for non-reading kinds.
func Line(u pipeline.Update, host string) string {
	if u.Kind == pipeline.KindSeen {
		return ""
	}
	var b strings.Builder
	b.WriteString("rtl_amr,meter_id=")
	b.WriteString(strconv.FormatUint(uint64(u.Meter.ID), 10))
	b.WriteString(",name=" + tagEscaper.Replace(u.Meter.Name))
	b.WriteString(",type=" + tagEscaper.Replace(u.Meter.Type))
	b.WriteString(",host=" + tagEscaper.Replace(host))
	b.WriteString(" total=" + strconv.FormatFloat(u.Total, 'f', -1, 64))
	b.WriteString(",raw=" + strconv.FormatUint(uint64(u.Raw), 10) + "i")
	if u.HasRate {
		b.WriteString(",rate=" + strconv.FormatFloat(u.Rate, 'f', -1, 64))
	}
	b.WriteString(" " + strconv.FormatInt(u.At.UnixNano(), 10))
	return b.String()
}

// Writer buffers lines and ships them with retry/backoff; Submit never blocks.
type Writer struct {
	URL, User, Password string
	Host                string
	Log                 *slog.Logger
	Client              *http.Client
	MaxBuffer           int
	MinBackoff          time.Duration
	MaxBackoff          time.Duration

	mu   sync.Mutex
	buf  []string
	wake chan struct{}
}

// NewWriter creates a Writer with sane defaults.
func NewWriter(log *slog.Logger, url, user, pass, host string) *Writer {
	return &Writer{URL: url, User: user, Password: pass, Host: host, Log: log,
		Client:    &http.Client{Timeout: 15 * time.Second},
		MaxBuffer: 5000, MinBackoff: time.Second, MaxBackoff: time.Minute, wake: make(chan struct{}, 1)}
}

// Submit queues an update. Drops the oldest line when the buffer is full.
func (w *Writer) Submit(u pipeline.Update) {
	line := Line(u, w.Host)
	if line == "" {
		return
	}
	w.mu.Lock()
	if len(w.buf) >= w.MaxBuffer {
		w.buf = w.buf[1:]
		w.Log.Warn("vm buffer full, dropping oldest line")
	}
	w.buf = append(w.buf, line)
	w.mu.Unlock()
	select {
	case w.wake <- struct{}{}:
	default:
	}
}

// Pending returns the number of queued lines.
func (w *Writer) Pending() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.buf)
}

func (w *Writer) take(n int) []string {
	w.mu.Lock()
	defer w.mu.Unlock()
	if n > len(w.buf) {
		n = len(w.buf)
	}
	return append([]string(nil), w.buf[:n]...)
}

func (w *Writer) drop(n int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if n > len(w.buf) {
		n = len(w.buf)
	}
	w.buf = w.buf[n:]
}

func (w *Writer) post(ctx context.Context, lines []string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, w.URL+"/write", bytes.NewReader([]byte(strings.Join(lines, "\n")+"\n")))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "text/plain; charset=utf-8")
	if w.User != "" {
		req.SetBasicAuth(w.User, w.Password)
	}
	resp, err := w.Client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	if resp.StatusCode/100 != 2 {
		return fmt.Errorf("vm write: HTTP %d", resp.StatusCode)
	}
	return nil
}

// Run ships buffered lines until ctx ends (then makes one last flush attempt).
func (w *Writer) Run(ctx context.Context) {
	backoff := w.MinBackoff
	for {
		for w.Pending() > 0 {
			lines := w.take(200)
			if err := w.post(ctx, lines); err != nil {
				if ctx.Err() != nil {
					return
				}
				w.Log.Warn("vm write failed, will retry", "err", err, "pending", w.Pending(), "in", backoff)
				select {
				case <-ctx.Done():
					return
				case <-time.After(backoff):
				}
				backoff = min(backoff*2, w.MaxBackoff)
				continue
			}
			backoff = w.MinBackoff
			w.drop(len(lines))
		}
		select {
		case <-ctx.Done():
			return
		case <-w.wake:
		}
	}
}
