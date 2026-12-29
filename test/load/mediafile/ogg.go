package mediafile

import (
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"time"
)

const (
	oggHead      = 27 // bytes before the table of a page
	oggContinued = 1
	oggFirst     = 2
	oggLast      = 4

	opusRate    = 48000 // Ogg counts the time of Opus always so
	opusPacket  = opusRate / 50
	voiceLeast  = 5 * time.Second
	voiceMost   = time.Minute
	voiceSecond = 3800 // bytes of our voice, with the pages
)

var oggTable = func() (t [256]uint32) {
	for i := range t {
		c := uint32(i) << 24
		for range 8 {
			c = c<<1 ^ c>>31*0x04c11db7
		}
		t[i] = c
	}
	return t
}()

// oggSum is the checksum of a page whose own field is empty.
func oggSum(page []byte) (sum uint32) {
	for _, b := range page {
		sum = sum<<8 ^ oggTable[byte(sum>>24)^b]
	}
	return sum
}

// oggWriter puts packets into pages.
type oggWriter struct {
	out         []byte
	serial, seq uint32
	table, body []byte
	granule     int64 // the time at the end of the last packet that ends in this page
	inside      bool  // a packet goes on from the page before
}

func newOggWriter(serial uint32, size int) *oggWriter {
	return &oggWriter{out: make([]byte, 0, size), serial: serial, granule: -1}
}

func (w *oggWriter) packet(p []byte, granule int64) {
	for started := false; ; started = true {
		if len(w.table) == 255 {
			w.flush(false)
			w.inside = started
		}
		n := min(len(p), 255)
		w.table, w.body, p = append(w.table, byte(n)), append(w.body, p[:n]...), p[n:]
		if n < 255 {
			w.granule = granule
			return
		}
	}
}

func (w *oggWriter) flush(last bool) {
	var flags byte
	if w.inside {
		flags |= oggContinued
	}
	if w.seq == 0 {
		flags |= oggFirst
	}
	if last {
		flags |= oggLast
	}
	from := len(w.out)
	w.out = append(w.out, 'O', 'g', 'g', 'S', 0, flags)
	w.out = binary.LittleEndian.AppendUint64(w.out, uint64(w.granule))
	w.out = binary.LittleEndian.AppendUint32(w.out, w.serial)
	w.out = binary.LittleEndian.AppendUint32(w.out, w.seq)
	w.out = append(w.out, 0, 0, 0, 0, byte(len(w.table)))
	w.out = append(append(w.out, w.table...), w.body...)
	binary.LittleEndian.PutUint32(w.out[from+22:], oggSum(w.out[from:]))
	w.seq++
	w.table, w.body, w.granule, w.inside = w.table[:0], w.body[:0], -1, false
}

// readOgg returns the packets of a file with one stream, and its length in samples.
func readOgg(data []byte) (packets [][]byte, samples int64, err error) {
	var serial, seq uint32
	var open []byte // a packet that goes on
	inside := false
	for last := false; len(data) > 0; seq++ {
		if last {
			return nil, 0, errors.New("something comes after the last page")
		}
		if len(data) < oggHead || string(data[:4]) != "OggS" || data[4] != 0 || len(data) < oggHead+int(data[26]) {
			return nil, 0, errors.New("no page where one must be")
		}
		table := data[oggHead : oggHead+int(data[26])]
		size := oggHead + len(table)
		for _, n := range table {
			size += int(n)
		}
		if len(data) < size {
			return nil, 0, errors.New("a page is cut")
		}
		page := append([]byte(nil), data[:size]...)
		clear(page[22:26])
		flags := page[5]
		switch {
		case oggSum(page) != binary.LittleEndian.Uint32(data[22:]):
			return nil, 0, errors.New("a page has a wrong checksum")
		case seq == 0:
			serial = binary.LittleEndian.Uint32(page[14:])
		case serial != binary.LittleEndian.Uint32(page[14:]):
			return nil, 0, errors.New("there is a second stream")
		}
		if binary.LittleEndian.Uint32(page[18:]) != seq || (flags&oggFirst != 0) != (seq == 0) || (flags&oggContinued != 0) != inside {
			return nil, 0, errors.New("a page is missing")
		}
		if g := int64(binary.LittleEndian.Uint64(page[6:])); g != -1 {
			if g < samples {
				return nil, 0, errors.New("the time goes back")
			}
			samples = g
		}
		body := page[oggHead+len(table):]
		for _, n := range table {
			open, body = append(open, body[:n]...), body[n:]
			if inside = n == 255; !inside {
				packets, open = append(packets, open), nil
			}
		}
		last = flags&oggLast != 0
		data = data[size:]
		if len(data) == 0 && (!last || inside) {
			return nil, 0, errors.New("the end is missing")
		}
	}
	return packets, samples, nil
}

// voice makes a voice note: the longer the larger, from 5 seconds to a minute. What
// is still missing then goes into the comments of the file.
func voice(s Spec, name string) (*File, error) {
	data, err := originals.ReadFile("originals/voice.opus")
	if err != nil {
		return nil, fmt.Errorf("mediafile: %w", err)
	}
	packets, _, err := readOgg(data)
	if err == nil && len(packets) < 3 {
		err = errOriginal
	}
	if err != nil {
		return nil, fmt.Errorf("mediafile: voice.opus: %w", err)
	}
	head, sound := packets[0], packets[2:]
	skip := int64(binary.LittleEndian.Uint16(head[10:]))
	length := min(max(time.Duration(s.Bytes)*time.Second/voiceSecond, voiceLeast), voiceMost).Truncate(20 * time.Millisecond)
	count := int((int64(length.Seconds()*opusRate) + skip + opusPacket - 1) / opusPacket)

	// Another file starts at another place of the voice.
	first := int(s.Seed % uint64(len(sound)))
	used := 0
	for i := range count {
		used += len(sound[(first+i)%len(sound)]) + 1
	}
	used += count/50*oggHead + 200 // the pages, and the head
	w := newOggWriter(uint32(s.Seed^s.Seed>>32), max(s.Bytes, used)+4096)
	w.packet(head, 0)
	w.flush(false)
	w.packet(opusTags(s.Seed, max(s.Bytes-used-(s.Bytes-used)/200, room)), 0)
	w.flush(false)
	for i := range count {
		w.packet(sound[(first+i)%len(sound)], min(int64(i+1)*opusPacket, int64(length.Seconds()*opusRate)+skip))
		if i%50 == 49 || i == count-1 {
			w.flush(i == count-1)
		}
	}
	return &File{Data: w.out, MIME: "audio/ogg", Name: name, Length: length}, nil
}

// opusTags is the comment packet, with one comment that fills it.
func opusTags(seed uint64, size int) []byte {
	const vendor, field = "load test", "NOTE="
	text := field + base64.StdEncoding.EncodeToString(noise(seed, (size-32)/4*3))
	b := binary.LittleEndian.AppendUint32([]byte("OpusTags"), uint32(len(vendor)))
	b = binary.LittleEndian.AppendUint32(append(b, vendor...), 1)
	b = binary.LittleEndian.AppendUint32(b, uint32(len(text)))
	return append(b, text...)
}

func checkOpus(data []byte) error {
	packets, samples, err := readOgg(data)
	if err != nil {
		return err
	}
	if len(packets) < 3 || len(packets[0]) < 19 || string(packets[0][:8]) != "OpusHead" || !tagsFit(packets[1]) {
		return errors.New("it holds no Opus")
	}
	for _, p := range packets[2:] {
		if len(p) == 0 {
			return errors.New("a packet is empty")
		}
	}
	if skip := int64(binary.LittleEndian.Uint16(packets[0][10:])); samples <= skip || samples > math.MaxInt32 {
		return errors.New("it has no length")
	}
	return nil
}

// tagsFit reports whether all lengths in the comment packet are right.
func tagsFit(b []byte) bool {
	const name = "OpusTags"
	if len(b) < len(name) || string(b[:len(name)]) != name {
		return false
	}
	b = b[len(name):]
	number := func() (n int, ok bool) {
		if len(b) < 4 {
			return 0, false
		}
		n, b = int(binary.LittleEndian.Uint32(b)), b[4:]
		return n, true
	}
	skip := func() bool {
		n, ok := number()
		if !ok || n > len(b) {
			return false
		}
		b = b[n:]
		return true
	}
	if !skip() {
		return false
	}
	count, ok := number()
	for range count {
		if ok = ok && skip(); !ok {
			return false
		}
	}
	return ok
}
