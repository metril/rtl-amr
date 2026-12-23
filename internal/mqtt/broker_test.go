package mqtt

import (
	"context"
	"io"
	"log/slog"
	"net"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/eclipse/paho.golang/packets"

	"github.com/metril/rtl-amr/internal/config"
	"github.com/metril/rtl-amr/internal/pipeline"
)

// fakeBroker records retained publishes. It ignores wills, so only an explicit
// publish can change a retained value.
type fakeBroker struct {
	ln net.Listener

	mu         sync.Mutex
	retained   map[string]string
	failSubs   int // number of SUBSCRIBEs to reject
	subscribed int
}

func newFakeBroker(t *testing.T, failSubs int) *fakeBroker {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	b := &fakeBroker{ln: ln, retained: map[string]string{}, failSubs: failSubs}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go b.serve(conn)
		}
	}()
	return b
}

func (b *fakeBroker) serve(conn net.Conn) {
	defer conn.Close()
	for {
		p, err := packets.ReadPacket(conn)
		if err != nil {
			return
		}
		var reply *packets.ControlPacket
		switch c := p.Content.(type) {
		case *packets.Connect:
			reply = packets.NewControlPacket(packets.CONNACK)
		case *packets.Subscribe:
			reply = packets.NewControlPacket(packets.SUBACK)
			a := reply.Content.(*packets.Suback)
			a.PacketID, a.Reasons = c.PacketID, make([]byte, len(c.Subscriptions))
			b.mu.Lock()
			b.subscribed++
			if b.subscribed <= b.failSubs {
				for i := range a.Reasons {
					a.Reasons[i] = 0x80
				}
			}
			b.mu.Unlock()
		case *packets.Publish:
			if c.Retain {
				b.mu.Lock()
				b.retained[c.Topic] = string(c.Payload)
				b.mu.Unlock()
			}
			reply = packets.NewControlPacket(packets.PUBACK)
			reply.Content.(*packets.Puback).PacketID = c.PacketID
		case *packets.Pingreq:
			reply = packets.NewControlPacket(packets.PINGRESP)
		case *packets.Disconnect:
			return
		}
		if reply != nil {
			if _, err := reply.WriteTo(conn); err != nil {
				return
			}
		}
	}
}

func (b *fakeBroker) get(topic string) string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.retained[topic]
}

func (b *fakeBroker) await(t *testing.T, topic string) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); b.get(topic) == ""; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("nothing retained on %s", topic)
		}
	}
}

var testMeter = config.Meter{ID: 12345678, Name: "House", Type: "electric", Multiplier: 1, Unit: "kWh"}

func testClient(t *testing.T, addr net.Addr) *Client {
	t.Helper()
	host, port, err := net.SplitHostPort(addr.String())
	if err != nil {
		t.Fatal(err)
	}
	n, _ := strconv.Atoi(port)
	c := New(slog.New(slog.NewTextHandler(io.Discard, nil)),
		config.MQTT{Host: host, Port: n, TopicPrefix: "rtl_amr", DiscoveryPrefix: "homeassistant"},
		[]config.Meter{testMeter}, "test", nil)
	c.reconnect, c.settle = 10*time.Millisecond, 10*time.Millisecond
	return c
}

// run starts c and returns a function that stops it and waits for Run.
func run(t *testing.T, c *Client) (stop func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx) }()
	t.Cleanup(cancel)
	return func() {
		t.Helper()
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(time.Second):
			t.Fatal("Run did not return")
		}
	}
}

func TestCleanStopLeavesOffline(t *testing.T) {
	t.Parallel()
	b := newFakeBroker(t, 0)
	c := testClient(t, b.ln.Addr())
	c.Submit(pipeline.Update{Meter: testMeter, Raw: 1, Total: 1, At: time.Now()})
	stop := run(t, c)
	b.await(t, c.topics.State(testMeter.ID)) // connect sequence finished
	stop()
	if got := b.get(c.topics.Availability()); got != "offline" {
		t.Fatalf("availability %q", got)
	}
}

// Stopping while the broker never answers must not hang or leave autopaho running.
func TestStopWhileUnreachable(t *testing.T) {
	t.Parallel()
	ln, err := net.Listen("tcp", "127.0.0.1:0") // accepts into the backlog, never replies
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	c := testClient(t, ln.Addr())
	stop := run(t, c)
	time.Sleep(50 * time.Millisecond)
	stop()
	select {
	case <-c.cm.Done():
	case <-time.After(time.Second):
		t.Fatal("connection manager still running")
	}
}

func TestPendingStateOutlastsSubscribeRetry(t *testing.T) {
	t.Parallel()
	b := newFakeBroker(t, 1)
	c := testClient(t, b.ln.Addr())
	c.opTimeout, c.retryDelay = 200*time.Millisecond, 300*time.Millisecond
	c.Submit(pipeline.Update{Meter: testMeter, Raw: 1, Total: 1, At: time.Now()})
	stop := run(t, c)
	// The floor rises only when a publish succeeds; a dead context can still
	// put the packet on the wire, so the broker alone proves nothing.
	for deadline := time.Now().Add(2 * time.Second); c.guard.Allow(testMeter.ID, 0); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("pending state publish did not succeed")
		}
	}
	stop()
}
