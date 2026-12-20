// Package decode wraps github.com/bemasher/rtlamr as a library to decode
// Itron ERT SCM messages from an rtl_tcp IQ byte stream.
package decode

import (
	"context"
	"fmt"
	"time"

	"github.com/bemasher/rtlamr/protocol"
	"github.com/bemasher/rtlamr/scm" // also registers the "scm" parser
)

// Reading is one decoded SCM broadcast.
type Reading struct {
	ID   uint32
	Type uint8
	Raw  uint32
	At   time.Time
}

// Decoder decodes fixed-size IQ blocks. Not safe for concurrent use.
type Decoder struct {
	d   protocol.Decoder
	ids map[uint32]struct{}
}

// New builds an SCM-only decoder. symbolLength is rtlamr's -symbollength
// (passed to the parser as the chip length); ids filters meters (empty = all).
func New(symbolLength int, ids []uint32) (*Decoder, error) {
	p, err := protocol.NewParser("scm", symbolLength)
	if err != nil {
		return nil, fmt.Errorf("rtlamr scm parser: %w", err)
	}
	dec := &Decoder{d: protocol.NewDecoder(), ids: map[uint32]struct{}{}}
	dec.d.RegisterProtocol(p)
	dec.d.Allocate()
	for _, id := range ids {
		dec.ids[id] = struct{}{}
	}
	return dec, nil
}

// SampleRate is the rate rtl_tcp must be set to: DataRate(32768) * symbolLength.
func (d *Decoder) SampleRate() uint32 { return uint32(d.d.Cfg.SampleRate) }

// CenterFreq is the protocol default centre frequency (Hz).
func (d *Decoder) CenterFreq() uint32 { return d.d.Cfg.CenterFreq }

// BlockBytes is the number of IQ bytes consumed per Process call.
func (d *Decoder) BlockBytes() int { return d.d.Cfg.BlockSize2 }

// Process decodes one block of exactly BlockBytes bytes.
func (d *Decoder) Process(block []byte, now time.Time) []Reading {
	var out []Reading
	for msg := range d.d.Decode(block) {
		id := msg.MeterID()
		if len(d.ids) > 0 {
			if _, ok := d.ids[id]; !ok {
				continue
			}
		}
		m, ok := msg.(scm.SCM)
		if !ok {
			continue
		}
		raw, typ := m.Consumption, m.Type
		out = append(out, Reading{ID: id, Type: typ, Raw: raw, At: now})
	}
	return out
}

// feed appends chunk to pending, decodes every complete block and returns the
// remaining partial block. An empty chunk is a gap marker and discards pending.
func (d *Decoder) feed(pending, chunk []byte, emit func(Reading) bool) ([]byte, bool) {
	if len(chunk) == 0 {
		return pending[:0], true
	}
	bs := d.BlockBytes()
	pending = append(pending, chunk...)
	for len(pending) >= bs {
		for _, r := range d.Process(pending[:bs], time.Now()) {
			if !emit(r) {
				return pending, false
			}
		}
		pending = pending[:copy(pending, pending[bs:])]
	}
	return pending, true
}

// Run re-blocks the byte stream from in and emits readings on out until in
// closes or ctx ends.
func (d *Decoder) Run(ctx context.Context, in <-chan []byte, out chan<- Reading) {
	pending := make([]byte, 0, d.BlockBytes()*2)
	emit := func(r Reading) bool {
		select {
		case out <- r:
			return true
		case <-ctx.Done():
			return false
		}
	}
	for {
		select {
		case <-ctx.Done():
			return
		case chunk, ok := <-in:
			if !ok {
				return
			}
			var cont bool
			if pending, cont = d.feed(pending, chunk, emit); !cont {
				return
			}
		}
	}
}
