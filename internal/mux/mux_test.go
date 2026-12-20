package mux

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net"
	"sync"
	"testing"
	"time"
)

var testHeader = []byte{'R', 'T', 'L', '0', 0, 0, 0, 5, 0, 0, 0, 29}

func quiet() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

type fakeUpstream struct {
	ln   net.Listener
	mu   sync.Mutex
	recv bytes.Buffer
	conn chan net.Conn
}

func newFake(t *testing.T) *fakeUpstream {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	f := &fakeUpstream{ln: ln, conn: make(chan net.Conn, 1)}
	t.Cleanup(func() { ln.Close() })
	go func() {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		_, _ = c.Write(testHeader)
		f.conn <- c
		buf := make([]byte, 64)
		for {
			n, err := c.Read(buf)
			f.mu.Lock()
			f.recv.Write(buf[:n])
			f.mu.Unlock()
			if err != nil {
				return
			}
		}
	}()
	return f
}

func (f *fakeUpstream) received() []byte {
	f.mu.Lock()
	defer f.mu.Unlock()
	return bytes.Clone(f.recv.Bytes())
}

func start(t *testing.T, queue int) (*Mux, *fakeUpstream, string) {
	t.Helper()
	f := newFake(t)
	m := New(quiet(), queue)
	addr, err := m.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go m.Serve(ctx)
	go m.RunUpstream(ctx, f.ln.Addr().String(), []Command{{CmdSampleRate, 1048576}})
	return m, f, addr.String()
}

func dial(t *testing.T, addr string) net.Conn {
	t.Helper()
	c, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	_ = c.SetDeadline(time.Now().Add(10 * time.Second))
	return c
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("timeout")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestFanOutIdentical(t *testing.T) {
	t.Parallel()
	m, f, addr := start(t, 64)
	c1, c2 := dial(t, addr), dial(t, addr)
	waitFor(t, func() bool { return m.Clients() == 2 })
	up := <-f.conn

	payload := make([]byte, 40000)
	for i := range payload {
		payload[i] = byte(i * 7)
	}
	go up.Write(payload)

	for _, c := range []net.Conn{c1, c2} {
		got := make([]byte, headerLen+len(payload))
		if _, err := io.ReadFull(c, got); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got[:headerLen], testHeader) || !bytes.Equal(got[headerLen:], payload) {
			t.Fatal("client stream mismatch")
		}
	}
}

func TestClientCommandsDroppedNotForwarded(t *testing.T) {
	t.Parallel()
	m, f, addr := start(t, 64)
	c := dial(t, addr)
	waitFor(t, func() bool { return m.Clients() == 1 })
	<-f.conn
	if _, err := c.Write([]byte{CmdCenterFreq, 0, 0x36, 0x00, 0x00}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { return m.DroppedCommands() == 1 })
	// Owner command goes through, and is the only thing upstream sees after init.
	if err := m.Send(Command{CmdPPM, 7}); err != nil {
		t.Fatal(err)
	}
	want := []byte{CmdSampleRate, 0, 0x10, 0, 0, CmdPPM, 0, 0, 0, 7}
	waitFor(t, func() bool { return len(f.received()) >= len(want) })
	time.Sleep(20 * time.Millisecond)
	if got := f.received(); !bytes.Equal(got, want) {
		t.Fatalf("upstream got %x want %x", got, want)
	}
}

func TestSlowClientDropped(t *testing.T) {
	t.Parallel()
	m, f, addr := start(t, 4)
	slow := dial(t, addr) // never reads
	_ = slow
	waitFor(t, func() bool { return m.Clients() == 1 })
	up := <-f.conn
	dec, cancel := m.Subscribe(true)
	defer cancel()
	got := make(chan int, 1)
	go func() {
		n := 0
		for b := range dec {
			n += len(b)
		}
		got <- n
	}()

	chunk := make([]byte, chunkSize)
	deadline := time.Now().Add(20 * time.Second)
	for m.SlowDrops() == 0 {
		if time.Now().After(deadline) {
			t.Fatal("slow client never dropped")
		}
		if _, err := up.Write(chunk); err != nil {
			t.Fatal(err)
		}
	}
	waitFor(t, func() bool { return m.Clients() == 0 })
	// Decoder subscriber still alive and receiving.
	cancel()
	if n := <-got; n == 0 {
		t.Fatal("decoder subscriber received nothing")
	}
}

func TestEvenChunksOnly(t *testing.T) {
	t.Parallel()
	m, f, _ := start(t, 64)
	ch, cancel := m.Subscribe(true)
	defer cancel()
	up := <-f.conn
	go func() {
		for i := 0; i < 5; i++ { // odd-sized writes
			_, _ = up.Write(make([]byte, 7))
			time.Sleep(5 * time.Millisecond)
		}
	}()
	total := 0
	deadline := time.After(10 * time.Second)
	for total < 34 {
		select {
		case b := <-ch:
			if len(b)%2 != 0 {
				t.Fatalf("odd chunk len %d", len(b))
			}
			total += len(b)
		case <-deadline:
			t.Fatalf("got %d bytes", total)
		}
	}
}

func TestGapMarkerAfterDrop(t *testing.T) {
	t.Parallel()
	m := New(quiet(), 1) // priority queue = 4
	ch, cancel := m.Subscribe(true)
	defer cancel()
	for i := 0; i < 6; i++ {
		m.broadcast([]byte{1, 2})
	}
	for i := 0; i < 4; i++ {
		if b := <-ch; len(b) != 2 {
			t.Fatal("expected data")
		}
	}
	m.broadcast([]byte{3, 4})
	if b := <-ch; len(b) != 0 {
		t.Fatalf("expected gap marker first, got %v", b)
	}
	if b := <-ch; len(b) != 2 || b[0] != 3 {
		t.Fatalf("expected data after gap, got %v", b)
	}
}

func TestNonPriorityInProcessOverflowNoPanic(t *testing.T) {
	t.Parallel()
	m := New(quiet(), 1)
	_, cancel := m.Subscribe(false)
	defer cancel()
	for i := 0; i < 5; i++ {
		m.broadcast([]byte{1, 2})
	}
}
