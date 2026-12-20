// Package mux fans one upstream rtl_tcp connection out to many clients.
package mux

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

// rtl_tcp command opcodes.
const (
	CmdCenterFreq byte = 0x01
	CmdSampleRate byte = 0x02
	CmdGainMode   byte = 0x03
	CmdGain       byte = 0x04
	CmdPPM        byte = 0x05
	CmdAGC        byte = 0x08
)

const (
	headerLen = 12
	chunkSize = 16384
	cmdLen    = 5
)

// Command is a 5-byte rtl_tcp command: opcode + big-endian uint32.
type Command struct {
	Op  byte
	Arg uint32
}

func (c Command) bytes() []byte {
	b := make([]byte, cmdLen)
	b[0] = c.Op
	binary.BigEndian.PutUint32(b[1:], c.Arg)
	return b
}

type sub struct {
	ch       chan []byte
	priority bool
	conn     net.Conn // nil for in-process subscribers
	gap      bool     // a chunk was discarded; signal before the next one
}

// Mux owns the upstream connection and the client fan-out.
type Mux struct {
	log      *slog.Logger
	queue    int
	hdrReady chan struct{}

	mu     sync.Mutex
	header []byte
	subs   map[*sub]struct{}

	upMu sync.Mutex
	up   net.Conn

	ln       net.Listener
	lastData atomic.Int64
	dropped  atomic.Int64 // client commands discarded
	slowDrop atomic.Int64 // clients dropped for being slow
}

// New creates a Mux. queue is the per-client buffer in 16 KiB chunks.
func New(log *slog.Logger, queue int) *Mux {
	if queue < 1 {
		queue = 256
	}
	return &Mux{log: log, queue: queue, hdrReady: make(chan struct{}), subs: map[*sub]struct{}{}}
}

// Listen binds the client listener and returns its address.
func (m *Mux) Listen(addr string) (net.Addr, error) {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	m.ln = ln
	return ln.Addr(), nil
}

// LastData is the time the last IQ bytes arrived from upstream (zero if never).
func (m *Mux) LastData() time.Time {
	n := m.lastData.Load()
	if n == 0 {
		return time.Time{}
	}
	return time.Unix(0, n)
}

// DroppedCommands counts client commands discarded.
func (m *Mux) DroppedCommands() int64 { return m.dropped.Load() }

// SlowDrops counts clients dropped because they fell behind.
func (m *Mux) SlowDrops() int64 { return m.slowDrop.Load() }

// Clients returns the number of connected network clients.
func (m *Mux) Clients() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	n := 0
	for s := range m.subs {
		if s.conn != nil {
			n++
		}
	}
	return n
}

// Subscribe registers an in-process subscriber. A priority subscriber is never
// removed; if its buffer is full the chunk is discarded instead.
func (m *Mux) Subscribe(priority bool) (<-chan []byte, func()) {
	size := m.queue
	if priority {
		size *= 4
	}
	s := &sub{ch: make(chan []byte, size), priority: priority}
	m.mu.Lock()
	m.subs[s] = struct{}{}
	m.mu.Unlock()
	return s.ch, func() { m.remove(s) }
}

func (m *Mux) remove(s *sub) {
	m.mu.Lock()
	if _, ok := m.subs[s]; ok {
		delete(m.subs, s)
		close(s.ch)
	}
	m.mu.Unlock()
	if s.conn != nil {
		_ = s.conn.Close()
	}
}

// A gap is the zero-length chunk delivered to in-process subscribers to signal
// that data was lost or the stream restarted: reset any partial buffers.

// trySend delivers chunk without blocking; false means the buffer is full.
// Callers hold m.mu. A pending gap marker is delivered first.
func trySend(s *sub, chunk []byte) bool {
	if s.gap {
		select {
		case s.ch <- []byte{}:
			s.gap = false
		default:
			return false
		}
	}
	select {
	case s.ch <- chunk:
		return true
	default:
		return false
	}
}

func (m *Mux) broadcast(chunk []byte) {
	var victims []*sub
	m.mu.Lock()
	for s := range m.subs {
		if trySend(s, chunk) {
			continue
		}
		switch {
		case s.priority:
			s.gap = true
			m.log.Warn("decoder subscriber behind, discarding chunk")
		case s.conn != nil:
			victims = append(victims, s)
		default: // non-priority in-process subscriber: just lose the chunk
			s.gap = true
		}
	}
	m.mu.Unlock()
	for _, s := range victims {
		m.slowDrop.Add(1)
		m.log.Warn("dropping slow client", "remote", s.conn.RemoteAddr().String())
		m.remove(s)
	}
}

// markGap tells in-process subscribers the stream was interrupted.
func (m *Mux) markGap() {
	m.mu.Lock()
	for s := range m.subs {
		if s.conn == nil {
			s.gap = true
			trySend(s, []byte{}) // delivers the marker if there is room
		}
	}
	m.mu.Unlock()
}

// Send writes an owner command upstream.
func (m *Mux) Send(c Command) error {
	m.upMu.Lock()
	defer m.upMu.Unlock()
	if m.up == nil {
		return errors.New("upstream not connected")
	}
	_ = m.up.SetWriteDeadline(time.Now().Add(5 * time.Second))
	_, err := m.up.Write(c.bytes())
	return err
}

// RunUpstream connects to rtl_tcp at addr, applies init commands, and
// broadcasts IQ data until ctx ends, reconnecting on failure.
func (m *Mux) RunUpstream(ctx context.Context, addr string, init []Command) {
	failures := 0
	for ctx.Err() == nil {
		err := m.runOnce(ctx, addr, init)
		if ctx.Err() != nil {
			return
		}
		failures++
		if failures == 1 || failures%60 == 0 {
			m.log.Warn("upstream disconnected", "err", err, "attempts", failures)
		} else {
			m.log.Debug("upstream disconnected", "err", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Second):
		}
	}
}

func (m *Mux) runOnce(ctx context.Context, addr string, init []Command) error {
	d := net.Dialer{Timeout: 3 * time.Second}
	conn, err := d.DialContext(ctx, "tcp", addr)
	if err != nil {
		return err
	}
	defer conn.Close()
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()

	hdr := make([]byte, headerLen)
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, err := io.ReadFull(conn, hdr); err != nil {
		return fmt.Errorf("read header: %w", err)
	}
	_ = conn.SetReadDeadline(time.Time{})
	if string(hdr[:4]) != "RTL0" {
		return fmt.Errorf("bad dongle header %x", hdr[:4])
	}
	m.log.Info("upstream connected", "addr", addr, "tuner", binary.BigEndian.Uint32(hdr[4:8]), "gains", binary.BigEndian.Uint32(hdr[8:12]))

	m.mu.Lock()
	first := m.header == nil
	m.header = hdr
	m.mu.Unlock()
	if first {
		close(m.hdrReady)
	}

	m.upMu.Lock()
	m.up = conn
	m.upMu.Unlock()
	defer func() {
		m.upMu.Lock()
		m.up = nil
		m.upMu.Unlock()
	}()
	for _, c := range init {
		if err := m.Send(c); err != nil {
			return fmt.Errorf("send init command: %w", err)
		}
	}

	// New stream: any partial decoder state is stale.
	m.markGap()
	// IQ samples are byte pairs; only ever broadcast even-length chunks.
	var carry byte
	odd := false
	for {
		buf := make([]byte, chunkSize+1)
		off := 0
		if odd {
			buf[0], off = carry, 1
		}
		n, err := conn.Read(buf[off : off+chunkSize])
		total := off + n
		if total%2 == 1 {
			carry, odd = buf[total-1], true
			total--
		} else {
			odd = false
		}
		if n > 0 {
			m.lastData.Store(time.Now().UnixNano())
		}
		if total > 0 {
			m.broadcast(buf[:total])
		}
		if err != nil {
			return err
		}
	}
}

// Serve accepts clients until ctx ends. Listen must be called first.
func (m *Mux) Serve(ctx context.Context) {
	stop := context.AfterFunc(ctx, func() { _ = m.ln.Close() })
	defer stop()
	for {
		conn, err := m.ln.Accept()
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			m.log.Warn("accept failed", "err", err)
			time.Sleep(100 * time.Millisecond)
			continue
		}
		go m.serveClient(ctx, conn)
	}
}

func (m *Mux) serveClient(ctx context.Context, conn net.Conn) {
	defer conn.Close()
	select {
	case <-m.hdrReady:
	case <-ctx.Done():
		return
	}
	s := &sub{ch: make(chan []byte, m.queue), conn: conn}
	m.mu.Lock()
	hdr := m.header
	m.subs[s] = struct{}{}
	m.mu.Unlock()
	defer m.remove(s)
	remote := conn.RemoteAddr().String()
	m.log.Info("client connected", "remote", remote)
	defer m.log.Info("client disconnected", "remote", remote)

	// Reader: drop client commands.
	go func() {
		defer m.remove(s)
		b := make([]byte, cmdLen)
		for {
			if _, err := io.ReadFull(conn, b); err != nil {
				return
			}
			m.dropped.Add(1)
			m.log.Debug("dropped client command", "remote", remote, "cmd", fmt.Sprintf("%x", bytes.Clone(b)))
		}
	}()

	_ = conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
	if _, err := conn.Write(hdr); err != nil {
		return
	}
	for chunk := range s.ch {
		if len(chunk) == 0 {
			continue
		}
		_ = conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
		if _, err := conn.Write(chunk); err != nil {
			return
		}
	}
}
