package decode

import (
	"fmt"
	"strconv"
	"testing"
	"time"

	"github.com/bemasher/rtlamr/crc"
)

// buildPacket makes a valid 96-bit SCM packet as a bit string.
func buildPacket(id, consumption uint32) string {
	const preamble = "111110010101001100000"
	bits := preamble
	bits += fmt.Sprintf("%02b", id>>24&3) // ID high 2 bits
	bits += "000"                         // spare bit + tamper phy
	bits += "0111"                        // ert type 7
	bits += "00"                          // tamper enc
	bits += fmt.Sprintf("%024b", consumption)
	bits += fmt.Sprintf("%024b", id&0xFFFFFF)
	bits += "0000000000000000"
	b := make([]byte, 12)
	for i := range b {
		v, _ := strconv.ParseUint(bits[i*8:i*8+8], 2, 8)
		b[i] = byte(v)
	}
	c := crc.NewCRC("BCH", 0, 0x6F63, 0)
	sum := c.Checksum(b[2:10])
	b[10], b[11] = byte(sum>>8), byte(sum)
	out := ""
	for _, x := range b {
		out += fmt.Sprintf("%08b", x)
	}
	return out
}

func modulate(bits string, chip int) []byte {
	var out []byte
	hi, lo := []byte{255, 127}, []byte{127, 127}
	for _, bit := range bits {
		first, second := hi, lo
		if bit == '0' {
			first, second = lo, hi
		}
		for i := 0; i < chip; i++ {
			out = append(out, first...)
		}
		for i := 0; i < chip; i++ {
			out = append(out, second...)
		}
	}
	return out
}

func TestRates(t *testing.T) {
	t.Parallel()
	d, err := New(32, nil)
	if err != nil {
		t.Fatal(err)
	}
	if d.SampleRate() != 32*32768 || d.SampleRate() != 1048576 {
		t.Fatalf("sample rate %d", d.SampleRate())
	}
	if d.CenterFreq() != 912600155 {
		t.Fatal(d.CenterFreq())
	}
}

func TestDecodeSynthetic(t *testing.T) {
	t.Parallel()
	const id, cons = 12345678, 424242
	d, err := New(32, []uint32{id})
	if err != nil {
		t.Fatal(err)
	}
	idle := []byte{127, 127}
	var stream []byte
	for i := 0; i < d.BlockBytes()*2/2; i++ {
		stream = append(stream, idle...)
	}
	stream = append(stream, modulate(buildPacket(id, cons), 32)...)
	for len(stream)%d.BlockBytes() != 0 || len(stream) < d.BlockBytes()*12 {
		stream = append(stream, idle...)
	}
	var got []Reading
	for i := 0; i+d.BlockBytes() <= len(stream); i += d.BlockBytes() {
		got = append(got, d.Process(stream[i:i+d.BlockBytes()], time.Now())...)
	}
	if len(got) == 0 {
		t.Fatal("no reading decoded")
	}
	if got[0].ID != id || got[0].Raw != cons {
		t.Fatalf("got %+v", got[0])
	}

	// filter excludes other meters
	d2, _ := New(32, []uint32{999})
	for i := 0; i+d2.BlockBytes() <= len(stream); i += d2.BlockBytes() {
		if r := d2.Process(stream[i:i+d2.BlockBytes()], time.Now()); len(r) != 0 {
			t.Fatalf("filter leak: %+v", r)
		}
	}
}

func TestGapDiscardsPartialBlock(t *testing.T) {
	t.Parallel()
	d, _ := New(32, nil)
	bs := d.BlockBytes()
	pending, _ := d.feed(nil, make([]byte, bs-2), func(Reading) bool { return true })
	if len(pending) != bs-2 {
		t.Fatalf("pending=%d", len(pending))
	}
	pending, _ = d.feed(pending, []byte{}, func(Reading) bool { return true })
	if len(pending) != 0 {
		t.Fatal("gap must discard the partial block")
	}
}
