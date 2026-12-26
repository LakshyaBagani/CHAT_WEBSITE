package calls

import (
	"context"
	"math/rand/v2"
	"sync/atomic"
	"time"

	"github.com/pion/rtp"
	"github.com/pion/webrtc/v4"
	"github.com/pion/webrtc/v4/pkg/media"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/fleet"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/stats"
)

// The test sound and pictures are random bytes behind real headers, in the
// sizes that a phone sends. The network, the TURN server and the media server
// treat them like real ones: none of them looks inside. Nobody decodes them, so
// a test says how well calls get through, and not how they look.
const (
	soundEvery   = 20 * time.Millisecond
	soundBytes   = 80 // 32 kbit/s
	pictureEvery = time.Second / 30
	keyEvery     = 60 // pictures
	keyBytes     = 42_000
	otherBytes   = 5_640 // together 1.5 Mbit/s
	width        = 1280
	height       = 720
)

type footage struct {
	sound    [][]byte
	pictures [][]byte
}

func newFootage() *footage {
	r := rand.NewChaCha8([32]byte{'c', 'h', 'a', 't'})
	bytes := func(n int) []byte {
		b := make([]byte, n)
		_, _ = r.Read(b) // never fails
		return b
	}
	f := &footage{}
	for range 50 {
		b := bytes(soundBytes)
		b[0] = 31 << 3 // Opus: CELT, all frequencies, 20 ms, mono, one frame
		f.sound = append(f.sound, b)
	}
	for i := range keyEvery {
		size, kind := otherBytes, uint32(1)
		if i == 0 {
			size, kind = keyBytes, 0
		}
		b := bytes(size)
		// VP8 (RFC 6386, 9.1): the kind, "show it", and the size of the first part.
		tag := kind | 1<<4 | uint32(size/10)<<5
		b[0], b[1], b[2] = byte(tag), byte(tag>>8), byte(tag>>16)
		if i == 0 {
			copy(b[3:], []byte{0x9d, 0x01, 0x2a, width & 0xff, width >> 8, height & 0xff, height >> 8})
		}
		f.pictures = append(f.pictures, b)
	}
	return f
}

// sampler is a track that takes sound or pictures.
type sampler interface {
	WriteSample(s media.Sample) error
}

// play sends a stream until ctx ends. It keeps the pace also after a pause of
// the machine: what is late is sent at once.
func play(ctx context.Context, to sampler, frames [][]byte, each time.Duration) {
	every := time.NewTicker(each)
	defer every.Stop()
	begin, i := time.Now(), rand.IntN(len(frames))
	if len(frames) == keyEvery {
		i = 0 // pictures start with a whole one
	}
	for n := 0; ; {
		for ; time.Duration(n)*each <= time.Since(begin); n++ {
			if to.WriteSample(media.Sample{Data: frames[i%len(frames)], Duration: each}) != nil {
				return
			}
			i++
		}
		select {
		case <-ctx.Done():
			return
		case <-every.C:
		}
	}
}

func newTracks(video bool) ([]*webrtc.TrackLocalStaticSample, error) {
	kinds := []string{webrtc.MimeTypeOpus}
	if video {
		kinds = append(kinds, webrtc.MimeTypeVP8)
	}
	var tracks []*webrtc.TrackLocalStaticSample
	for _, kind := range kinds {
		id := "sound"
		if kind == webrtc.MimeTypeVP8 {
			id = "picture"
		}
		t, err := webrtc.NewTrackLocalStaticSample(webrtc.RTPCodecCapability{MimeType: kind}, id, "load")
		if err != nil {
			return nil, err
		}
		tracks = append(tracks, t)
	}
	return tracks, nil
}

func (f *footage) send(ctx context.Context, tracks []*webrtc.TrackLocalStaticSample, run func(func())) {
	for _, t := range tracks {
		if t.Kind() == webrtc.RTPCodecTypeVideo {
			run(func() { play(ctx, t, f.pictures, pictureEvery) })
		} else {
			run(func() { play(ctx, t, f.sound, soundEvery) })
		}
	}
}

// What one stream sends, in kbit/s.
const (
	soundRate   = (soundBytes + headerBytes) * 8 / 20.0
	pictureRate = (keyBytes + (keyEvery-1)*otherBytes) * 8 * 30 / keyEvery / 1000.0
	headerBytes = 12 // of RTP
)

// Rate is how much must arrive in calls of a kind for each second in which they
// count as active, in kbit/s.
func Rate(k fleet.Cohort) float64 {
	rate := soundRate
	if isVideo(k) {
		rate += pictureRate
	}
	if k == fleet.GroupAudio || k == fleet.GroupVideo { // each person counts, and gets all others
		return rate * (plan.GroupCallPeople - 1)
	}
	return rate * 2 // only the caller counts, and both get something
}

// pulse remembers when sound and pictures have last arrived.
type pulse struct{ sound, pictures atomic.Int64 }

func (p *pulse) beat(kind webrtc.RTPCodecType, now time.Time) {
	if kind == webrtc.RTPCodecTypeVideo {
		p.pictures.Store(now.UnixNano())
	} else {
		p.sound.Store(now.UnixNano())
	}
}

// start gives pictures that have not come yet their time from now on.
func (p *pulse) start(now time.Time) {
	p.sound.CompareAndSwap(0, now.UnixNano())
	p.pictures.CompareAndSwap(0, now.UnixNano())
}

// stopped reports whether one of them has not come for too long.
func (p *pulse) stopped(now time.Time, video bool) bool {
	oldest := p.sound.Load()
	if video {
		oldest = min(oldest, p.pictures.Load())
	}
	return now.Sub(time.Unix(0, oldest)) > silenceMax
}

const (
	reportEvery = 5 * time.Second
	countEvery  = time.Second
	freeze      = 500 * time.Millisecond // without a new picture or sound
	history     = 4096                   // packets that can still come late
)

// meter measures one incoming stream.
type meter struct {
	stats *stats.Recorder
	name  string // of the cohort
	clock float64

	begun            bool
	first, high      int64 // sequence numbers without wrapping around
	seen             [history / 64]uint64
	got              int64
	reported, before int64 // high and got at the last report
	stamp            uint32
	arrived          time.Time // of the last new stamp
	jitter           float64   // seconds
	bytes            int64     // that are not in the numbers yet
}

// add takes a packet. It returns false for one that came twice.
func (m *meter) add(p *rtp.Packet, now time.Time) bool {
	m.bytes += int64(p.MarshalSize())
	if !m.begun {
		m.begun, m.first, m.high = true, int64(p.SequenceNumber), int64(p.SequenceNumber)
		m.reported, m.stamp, m.arrived = m.high-1, p.Timestamp, now
		m.mark(m.high)
		m.got = 1
		return true
	}
	seq := m.high + int64(int16(p.SequenceNumber-uint16(m.high))) //nolint:gosec // the wrap around is meant
	switch {
	case seq > m.high:
		for s := max(m.high+1, seq-history+1); s <= seq; s++ {
			m.seen[s%history/64] &^= 1 << (s % 64)
		}
		m.high = seq
	case seq <= m.high-history, seq < m.first, m.seen[seq%history/64]&(1<<(seq%64)) != 0:
		return false
	}
	m.mark(seq)
	m.got++
	if p.Timestamp != m.stamp && seq == m.high {
		// The packets of one picture belong together: only the first counts.
		moved := float64(int32(p.Timestamp-m.stamp)) / m.clock //nolint:gosec // the same
		if d := now.Sub(m.arrived).Seconds() - moved; d < 0 {
			m.jitter += (-d - m.jitter) / 16
		} else {
			m.jitter += (d - m.jitter) / 16
		}
		if now.Sub(m.arrived) > freeze {
			m.stats.Count(now, "freeze_"+m.name, 1)
		}
		m.stamp, m.arrived = p.Timestamp, now
	}
	return true
}

func (m *meter) mark(seq int64) { m.seen[seq%history/64] |= 1 << (seq % 64) }

// LossUnit is a whole in the numbers for lost packets: 1,000 of it are 1%.
const LossUnit = 100_000

func (m *meter) count(now time.Time) {
	m.stats.Count(now, "media_bytes_"+m.name, m.bytes)
	m.bytes = 0
}

func (m *meter) report(now time.Time) {
	want, got := m.high-m.reported, m.got-m.before
	m.reported, m.before = m.high, m.got
	if want <= 0 {
		return
	}
	m.stats.Value(now, "loss_"+m.name, max(want-got, 0)*LossUnit/want)
	m.stats.Value(now, "jitter_"+m.name, int64(m.jitter*1e6))
}

type packets interface {
	ReadRTP() (*rtp.Packet, error)
}

type remote struct{ *webrtc.TrackRemote }

func (r remote) ReadRTP() (*rtp.Packet, error) {
	p, _, err := r.TrackRemote.ReadRTP()
	return p, err
}

// listen reads a stream until it ends. heard is called for the first packet,
// and alive for every one.
func listen(from packets, clock uint32, name string, rec *stats.Recorder, heard func(), alive func(time.Time)) {
	m := &meter{stats: rec, name: name, clock: float64(clock)}
	var count, report time.Time // the next ones
	for {
		p, err := from.ReadRTP()
		if err != nil {
			if m.begun {
				m.count(time.Now())
				m.report(time.Now())
			}
			return // every error is the end of the call
		}
		now := time.Now()
		if !m.begun {
			heard()
			count, report = now.Add(countEvery), now.Add(reportEvery)
		}
		m.add(p, now)
		alive(now)
		if now.After(count) {
			m.count(now)
			count = now.Add(countEvery)
		}
		if now.After(report) {
			m.report(now)
			report = now.Add(reportEvery)
		}
	}
}
