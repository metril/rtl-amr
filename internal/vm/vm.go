// Package vm writes readings to VictoriaMetrics using the Influx line protocol.
package vm

import (
	"bytes"
	"context"
	"errors"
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
	b.WriteString(" " + strconv.FormatInt(u.Now.UnixNano(), 10))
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
	base uint64 // sequence number of buf[0]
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
		w.base++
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

// take copies up to n lines and returns them with the sequence number of the first.
func (w *Writer) take(n int) ([]string, uint64) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if n > len(w.buf) {
		n = len(w.buf)
	}
	return append([]string(nil), w.buf[:n]...), w.base
}

// drop removes n lines that started at sequence seq, tolerating lines that
// were trimmed from the front while the batch was in flight.
func (w *Writer) drop(seq uint64, n int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	k := int64(seq) + int64(n) - int64(w.base)
	if k <= 0 {
		return
	}
	if k > int64(len(w.buf)) {
		k = int64(len(w.buf))
	}
	w.buf = w.buf[k:]
	w.base += uint64(k)
}

type statusError struct{ code int }

func (e statusError) Error() string { return fmt.Sprintf("vm write: HTTP %d", e.code) }

// permanent reports whether retrying the same batch cannot succeed.
func (e statusError) permanent() bool {
	c := e.code
	return c >= 400 && c < 500 && c != 401 && c != 403 && c != 429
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
		return statusError{resp.StatusCode}
	}
	return nil
}

// Run ships buffered lines until ctx ends, then makes a final flush attempt
// with a fresh 5 s context.
func (w *Writer) Run(ctx context.Context) {
	defer w.finalFlush()
	backoff := w.MinBackoff
	for {
		for w.Pending() > 0 {
			lines, seq := w.take(200)
			if err := w.post(ctx, lines); err != nil {
				if ctx.Err() != nil {
					return
				}
				var se statusError
				if errors.As(err, &se) && se.permanent() {
					w.Log.Error("vm rejected batch, dropping it", "err", err, "lines", len(lines))
					w.drop(seq, len(lines))
					continue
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
			w.drop(seq, len(lines))
		}
		select {
		case <-ctx.Done():
			return
		case <-w.wake:
		}
	}
}

func (w *Writer) finalFlush() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for w.Pending() > 0 {
		lines, seq := w.take(200)
		if err := w.post(ctx, lines); err != nil {
			w.Log.Warn("vm final flush failed", "err", err, "pending", w.Pending())
			return
		}
		w.drop(seq, len(lines))
	}
}
