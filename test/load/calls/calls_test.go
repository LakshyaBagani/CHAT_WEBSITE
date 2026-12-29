package calls

import (
	"context"
	"fmt"
	"io"
	"math"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/pion/rtp"
	"github.com/pion/turn/v5"
	"github.com/pion/webrtc/v4"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/evidence"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/fake"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/fleet"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/phone"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/stats"
)

type script []struct {
	seq   uint16
	stamp uint32
	after time.Duration // since the packet before
}

func (s *script) ReadRTP() (*rtp.Packet, error) {
	if len(*s) == 0 {
		return nil, io.EOF
	}
	next := (*s)[0]
	*s = (*s)[1:]
	time.Sleep(next.after)
	return &rtp.Packet{Header: rtp.Header{Version: 2, SequenceNumber: next.seq, Timestamp: next.stamp}, Payload: make([]byte, 80)}, nil
}

func TestLossAndJitter(t *testing.T) {
	const each = 20 * time.Millisecond
	for name, c := range map[string]struct {
		drop, late, twice func(i int) bool
		loss              float64 // of 100,000
		jitter            float64 // ms, at least
	}{
		"perfect":        {loss: 0},
		"every tenth":    {drop: func(i int) bool { return i%10 == 5 }, loss: 10_000},
		"sent twice":     {twice: func(i int) bool { return i%10 == 5 }, loss: 0},
		"late by 15 ms":  {late: func(i int) bool { return i%2 == 1 }, loss: 0, jitter: 10},
		"half is lost":   {drop: func(i int) bool { return i%2 == 1 }, loss: 50_000},
		"lost at a turn": {drop: func(i int) bool { return i >= 36 && i < 86 }, loss: 20_000}, // the numbers start again at 65,536
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var s script
				wait := time.Duration(0)
				for i := range 250 {
					if c.drop != nil && c.drop(i) {
						wait += each
						continue
					}
					p := struct {
						seq   uint16
						stamp uint32
						after time.Duration
					}{uint16(65_500 + i), uint32(i * 960), wait + each} //nolint:gosec // wraps around on purpose
					wait = 0
					if c.late != nil && c.late(i) {
						p.after += 15 * time.Millisecond
						wait = -15 * time.Millisecond
					}
					s = append(s, p)
					if c.twice != nil && c.twice(i) {
						p.after = 0
						s = append(s, p)
					}
				}
				rec := stats.NewRecorder(time.Now())
				first, all := 0, 0
				listen(&s, 48_000, "x", rec, func() { first++ }, func(time.Time) { all++ })
				rec.End(func() map[string]int64 { return nil })
				var loss, jitter stats.Dist
				for _, w := range rec.Since(0) {
					loss.Merge(w.Times["loss_x"])
					jitter.Merge(w.Times["jitter_x"])
				}
				if first != 1 || all < 100 {
					t.Errorf("heard %d times, %d packets", first, all)
				}
				if got := loss.Quantile(1); got < c.loss*0.95 || got > c.loss*1.05 {
					t.Errorf("loss %v, want %v", got, c.loss)
				}
				if got := jitter.Millis(1); got < c.jitter || c.jitter == 0 && got > 1 {
					t.Errorf("jitter %v ms, want %v", got, c.jitter)
				}
			})
		})
	}
}

func TestFootageHasRealHeaders(t *testing.T) {
	f := newFootage()
	total := 0
	for i, p := range f.pictures {
		total += len(p)
		if key := p[0]&1 == 0; key != (i == 0) || key && (p[3] != 0x9d || p[4] != 0x01 || p[5] != 0x2a || int(p[6])|int(p[7])<<8 != width || int(p[8])|int(p[9])<<8 != height) {
			t.Errorf("picture %d has a wrong header", i)
		}
	}
	if rate := total * 8 * 30 / keyEvery; rate < 1_400_000 || rate > 1_600_000 {
		t.Errorf("the pictures have %d bit/s", rate)
	}
}

type level struct{ now atomic.Pointer[plan.Level] }

func (l *level) Level(time.Time) plan.Level { return *l.now.Load() }

func (l *level) set(users, pairs, rooms int) {
	l.now.Store(&plan.Level{Users: users, PairCalls: pairs, GroupRooms: rooms})
}

// hall is a small fleet in which everybody can call.
type hall struct {
	*testing.T

	backend *fake.Backend
	world   *phone.World
	phones  []*phone.Phone
	level   *level
}

func newHall(t *testing.T, shape fleet.Shape, start time.Time) *hall {
	t.Helper()
	b := fake.New()
	t.Cleanup(b.Close)
	log, err := evidence.NewWriter(t.TempDir(), 1, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = log.Close() })
	h := &hall{T: t, backend: b, level: &level{}}
	h.level.set(0, 0, 0)
	h.world = &phone.World{
		Backend: phone.NewBackend([]string{b.URL}, []string{b.URL}, 10), Shape: shape, Run: 1, Start: start,
		Stats: stats.NewRecorder(time.Now()), Log: log,
	}
	var ids, groups []uuid.UUID
	var sessions []*phone.Session
	for i := range shape.Accounts() {
		s, err := h.world.Backend.SignUp(t.Context(), i, phone.Number(0, i))
		if err != nil {
			t.Fatal(err)
		}
		ids, sessions = append(ids, s.UserID), append(sessions, s)
		h.phones = append(h.phones, phone.New(h.world, s))
	}
	for g := range shape.Groups() {
		var others []string
		members := shape.Members(fleet.Group(g))
		for _, m := range members[1:] {
			others = append(others, ids[m].String())
		}
		id, err := h.world.Backend.NewGroup(t.Context(), sessions[members[0]], uuid.New(), "Room", others)
		if err != nil {
			t.Fatal(err)
		}
		groups = append(groups, id)
	}
	h.world.Know(ids, groups)
	return h
}

func (h *hall) open(o Options) *Manager {
	h.Helper()
	m, err := New(h.world, o, h.level, h.phones)
	if err != nil {
		h.Fatal(err)
	}
	h.world.OnCall = m.Frame
	ctx, cancel := context.WithCancel(context.Background())
	for _, p := range h.phones {
		p.Open(ctx)
	}
	h.Cleanup(func() {
		m.Close()
		cancel()
		for _, p := range h.phones {
			p.Close()
		}
	})
	return m
}

func (h *hall) totals() (counts map[string]int64, times map[string]stats.Dist) {
	h.world.Stats.Tick(time.Now().Add(time.Minute), func() map[string]int64 { return nil })
	counts, times = map[string]int64{}, map[string]stats.Dist{}
	for _, w := range h.world.Stats.Since(0) {
		for k, v := range w.Counts {
			counts[k] += v
		}
		for k, v := range w.Times {
			d := times[k]
			d.Merge(v)
			times[k] = d
		}
	}
	return counts, times
}

func (h *hall) until(what string, ok func(counts map[string]int64, times map[string]stats.Dist) bool) (map[string]int64, map[string]stats.Dist) {
	h.Helper()
	for end := time.Now().Add(60 * time.Second); ; time.Sleep(200 * time.Millisecond) {
		counts, times := h.totals()
		if ok(counts, times) {
			return counts, times
		}
		if time.Now().After(end) {
			h.Fatalf("still not: %s: %v %v", what, counts, h.world.Problems())
		}
	}
}

// relay starts a TURN server. It ends with the test, or when stop is called.
func relay(t *testing.T, b *fake.Backend) (stop func()) {
	t.Helper()
	listener, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server, err := turn.NewServer(turn.ServerConfig{
		Realm: "test",
		AuthHandler: func(a *turn.RequestAttributes) (string, []byte, bool) {
			return a.Username, turn.GenerateAuthKey(a.Username, a.Realm, "password"), true
		},
		PacketConnConfigs: []turn.PacketConnConfig{{
			PacketConn:            listener,
			RelayAddressGenerator: &turn.RelayAddressGeneratorStatic{RelayAddress: net.IPv4(127, 0, 0, 1), Address: "127.0.0.1"},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	stop = sync.OnceFunc(func() { _ = server.Close() })
	t.Cleanup(stop)
	b.ICE = []any{map[string]any{"urls": []string{"turn:" + listener.LocalAddr().String() + "?transport=udp"}, "username": "user", "credential": "password"}}
	return stop
}

func TestCallsOfAllKinds(t *testing.T) {
	// Seven slots: number 1 has video, number 2 is relayed, number 6 is both.
	h := newHall(t, fleet.Shape{Users: 16, Pairs: 7, Medias: 1}, time.Now())
	relay(t, h.backend)
	h.level.set(16, 7, 0)
	h.open(Options{Relay: RelayBoth, Video: true})
	counts, times := h.until("seven calls with sound and numbers", func(counts map[string]int64, times map[string]stats.Dist) bool {
		n := int64(0)
		for _, k := range []fleet.Cohort{fleet.DirectAudio, fleet.DirectVideo, fleet.RelayAudio, fleet.RelayVideo} {
			if times["loss_"+string(k)].N() == 0 || counts["call_active_ms_"+string(k)] == 0 {
				return false
			}
			n += counts["call_ok_"+string(k)]
		}
		return n >= 7
	})
	for _, k := range []fleet.Cohort{fleet.DirectAudio, fleet.DirectVideo, fleet.RelayAudio, fleet.RelayVideo} {
		if failed := counts["call_failed_"+string(k)]; failed > 0 {
			t.Errorf("%s: %d calls have failed: %v", k, failed, counts)
		}
		// The person needs 100 ms to answer. Two seconds would be the time that
		// the library waits before it accepts a relay.
		if setup := times["call_setup_"+string(k)]; setup.N() == 0 || setup.Millis(0) < 100 || setup.Millis(1) >= 2000 {
			t.Errorf("%s: the set-up took %v ms", k, setup.Millis(1))
		}
		if counts["call_change_ms_"+string(k)] == 0 {
			t.Errorf("%s: the way to the call is not counted", k)
		}
		// The first and the last second are not whole, and a call is five seconds old.
		if rate := 8 * float64(counts["media_bytes_"+string(k)]) / float64(counts["call_active_ms_"+string(k)]); rate < 0.7*Rate(k) || rate > 1.4*Rate(k) {
			t.Errorf("%s: %.0f kbit/s, want about %.0f", k, rate, Rate(k))
		}
	}
	// Fewer calls are wanted: the others hang up.
	h.level.set(16, 0, 0)
	h.until("all have hung up", func(counts map[string]int64, _ map[string]stats.Dist) bool {
		return counts["call_ended_direct_audio"] == 4 && counts["call_ended_turn_video"] == 1
	})
}

// A good call that breaks is dropped. It has not failed as well.
func TestARelayThatStopsDropsTheCall(t *testing.T) {
	h := newHall(t, fleet.Shape{Users: 8, Pairs: 3, Medias: 1}, time.Now())
	stop := relay(t, h.backend)
	h.level.set(8, 3, 0)
	h.open(Options{Relay: RelayBoth})
	h.until("the relayed call is good", func(counts map[string]int64, _ map[string]stats.Dist) bool {
		return counts["call_ok_turn_audio"] == 1 && counts["call_active_ms_turn_audio"] > 0
	})
	stop()
	counts, _ := h.until("the relayed call is dropped", func(counts map[string]int64, _ map[string]stats.Dist) bool {
		return counts["call_dropped_turn_audio"] > 0
	})
	if counts["call_dropped_turn_audio"] != 1 || counts["call_failed_turn_audio"] != 0 || counts["call_dropped_direct_audio"] != 0 {
		t.Errorf("%v", counts)
	}
}

func TestPicturesThatStopAreNoticed(t *testing.T) {
	now := time.Now()
	for name, c := range map[string]struct {
		sound, pictures time.Duration // since the last one; 0 for never
		video, stopped  bool
	}{
		"both come":                  {time.Second, time.Second, true, false},
		"no sound":                   {6 * time.Second, time.Second, true, true},
		"no pictures":                {time.Second, 6 * time.Second, true, true},
		"no pictures, but no camera": {time.Second, 0, false, false},
		"pictures never came":        {time.Second, 0, true, true},
	} {
		var p pulse
		p.beat(webrtc.RTPCodecTypeAudio, now.Add(-c.sound))
		if c.pictures > 0 {
			p.beat(webrtc.RTPCodecTypeVideo, now.Add(-c.pictures))
		}
		p.start(now.Add(-7 * time.Second))
		if got := p.stopped(now, c.video); got != c.stopped {
			t.Errorf("%s: %v", name, got)
		}
	}
}

func TestExpectedMedia(t *testing.T) {
	// 80 bytes of sound in packets with 12 more, 50 times a second.
	for k, want := range map[fleet.Cohort]float64{
		fleet.DirectAudio: 2 * 36.8, fleet.GroupAudio: 4 * 36.8, fleet.PairVideo: 2 * (36.8 + 1499.04), fleet.GroupVideo: 4 * (36.8 + 1499.04),
	} {
		if got := Rate(k); math.Abs(got-want) > 0.1 {
			t.Errorf("%s: %v kbit/s, want %v", k, got, want)
		}
	}
	long, short := Probes(time.Hour, true), Probes(2*time.Minute, true)
	if len(long) != 2 || len(short) != 1 || short[0] != fleet.PairAudio || len(Probes(time.Hour, false)) != 1 {
		t.Errorf("calls of the first pair: %v, %v", long, short)
	}
}

func TestTheWayToTheNextCallCounts(t *testing.T) {
	const kind = fleet.DirectAudio
	now := time.Now()
	ago := func(d time.Duration) time.Time { return now.Add(-d) }
	for name, c := range map[string]struct {
		last, began time.Time
		change, ok  int64
	}{
		"the first call":           {time.Time{}, ago(800 * time.Millisecond), 800, 1},
		"after another one":        {ago(1500 * time.Millisecond), ago(900 * time.Millisecond), 1500, 1},
		"after a long time":        {ago(time.Hour), ago(time.Second), 6500, 1},
		"too slow, so it has none": {ago(7 * time.Second), ago(6 * time.Second), 0, 0},
	} {
		t.Run(name, func(t *testing.T) {
			h := &hall{T: t, world: &phone.World{Stats: stats.NewRecorder(now)}}
			p := &person{Manager: &Manager{world: h.world}}
			p.hears(kind, c.last, c.began, now)
			counts, _ := h.totals()
			if got := counts["call_change_ms_direct_audio"]; got != c.change {
				t.Errorf("%d ms, want %d", got, c.change)
			}
			if counts["call_ok_direct_audio"] != c.ok || counts["call_failed_direct_audio"] != 1-c.ok {
				t.Errorf("%v", counts)
			}
		})
	}
	p := &person{Manager: &Manager{world: &phone.World{Stats: stats.NewRecorder(now)}}}
	p.ended(kind, now, func() bool { return false })
	if !p.last.IsZero() {
		t.Error("no other call is wanted, so there is no change")
	}
	p.ended(kind, now, func() bool { return true })
	if !p.last.Equal(now) {
		t.Error("the end is not known")
	}
}

func TestARelayThatIsMissingIsNoticed(t *testing.T) {
	h := newHall(t, fleet.Shape{Users: 10, Pairs: 3, Medias: 1}, time.Now())
	h.level.set(10, 3, 0)
	h.open(Options{Relay: RelayOne})
	counts, _ := h.until("a relayed call has failed", func(counts map[string]int64, _ map[string]stats.Dist) bool {
		return counts["call_failed_turn_audio"] > 0 && counts["call_ok_direct_audio"] >= 2
	})
	if counts["call_ok_turn_audio"] != 0 {
		t.Error("a call without a relay counts as relayed")
	}
}

func TestDeadMediaServerIsNoticed(t *testing.T) {
	h := newHall(t, fleet.Shape{Users: 9, Pairs: 1, Rooms: 1, Medias: 1}, time.Now())
	h.level.set(9, 1, 1)
	h.open(Options{Video: true})
	h.until("the group call has failed, and the other works", func(counts map[string]int64, _ map[string]stats.Dist) bool {
		return counts["call_failed_group_video_livekit"] >= 5 && counts["call_ok_direct_audio"] == 1 && counts["call_ok_group_video"] == 0
	})
}

func TestCallsOfTheFirstPair(t *testing.T) {
	// The second minute has just begun.
	h := newHall(t, fleet.Shape{Users: 2, Medias: 1}, time.Now().Add(-59*time.Second))
	h.level.set(2, 0, 0)
	h.open(Options{Video: true})
	h.until("the pair talks", func(counts map[string]int64, _ map[string]stats.Dist) bool { return counts["call_ok_pair_audio"] == 1 })
	want := []string{"1m0s pair_audio", "2m0s pair_video", "5m30s pair_audio", "10m30s pair_video"}
	for n, w := range want {
		after, _, kind := probeAt(n)
		if got := fmt.Sprintf("%v %s", after, kind); got != w {
			t.Errorf("call %d: %s, want %s", n, got, w)
		}
	}
}

var _ sampler = (*webrtc.TrackLocalStaticSample)(nil)

// Each call of the plan is made by one worker, and nobody else makes one.
func TestTheWorkersShareTheCalls(t *testing.T) {
	line := plan.Timeline{{Name: "all", Phase: plan.Reference, Hold: time.Hour, Level: plan.Level{Users: 20_000, Senders: 4000, Sends: 800, PairCalls: 100, GroupRooms: 4}}}
	shape := fleet.ShapeFor(line, 1, 15, 3)
	slots, people, first := map[int]int{}, map[int]int{}, 0
	perWorker := make([]int, shape.Workers())
	for u := range shape.Accounts() {
		job, n := jobOf(shape, fleet.User(u))
		switch job {
		case idle:
			continue
		case probes:
			first++
		case dials:
			slots[n]++
		case meets:
			people[n/plan.GroupCallPeople]++
		}
		perWorker[shape.Owner(fleet.User(u))]++
	}
	if first != 1 || len(slots) != 100 || len(people) != 4 {
		t.Errorf("%d first pairs, %d calls of two and %d of groups", first, len(slots), len(people))
	}
	for slot, n := range slots {
		if n != 1 {
			t.Errorf("call %d is made %d times", slot, n)
		}
	}
	for room, n := range people {
		if n != plan.GroupCallPeople {
			t.Errorf("%d people are in room %d", n, room)
		}
	}
	for w, n := range perWorker {
		if share := (shape.Callers() + 2) / 3; w < shape.Chats && n > 0 || n > share {
			t.Errorf("worker %d has %d people in calls, its share is %d", w, n, share)
		}
	}
}
