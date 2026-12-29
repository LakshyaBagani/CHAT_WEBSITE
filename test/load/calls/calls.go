// Package calls holds the calls of the test users: real WebRTC connections with
// sound and pictures, direct or through the TURN server, and group calls in
// LiveKit. Each kind of call has numbers of its own.
package calls

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"net/url"
	"sync"
	"time"

	"github.com/livekit/protocol/logger"
	lksdk "github.com/livekit/server-sdk-go/v2"
	"github.com/pion/ice/v4"
	"github.com/pion/interceptor"
	"github.com/pion/webrtc/v4"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/e2e/app"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/fleet"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/phone"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
)

// Which side of a relayed call must use the TURN server.
const (
	NoRelay   = ""
	RelayOne  = "one"
	RelayBoth = "both"
)

// Options say how calls are set up.
type Options struct {
	// Direct are the STUN and TURN addresses for direct calls. Without any, only
	// the addresses of the machine are used.
	Direct []string `json:"direct,omitempty"`
	Relay  string   `json:"relay,omitempty"`
	// Video allows calls with pictures. Without it, all calls have sound only.
	Video bool `json:"video"`
}

// Pause is the longest time between two calls of a pair.
const Pause = 500 * time.Millisecond

const (
	setupLimit = 30 * time.Second // then a call has failed
	goodSetup  = 5 * time.Second  // longer ones have failed for the person
	reaction   = 100 * time.Millisecond
	shortest   = 120 * time.Second
	longest    = 240 * time.Second
	afterError = 3 * time.Second
	silenceMax = 5 * time.Second // without media, a call is lost
	inboxSize  = 256
	askLimit   = 10 * time.Second
	lookEvery  = 250 * time.Millisecond
	lookFirst  = 20 * time.Millisecond // until there is sound, because that time is measured
)

// Track says how much load there should be.
type Track interface {
	Level(at time.Time) plan.Level
}

// Manager holds the calls of the users of one worker. Close ends all of them
// and waits.
type Manager struct {
	world   *phone.World
	opts    Options
	track   Track
	api     *webrtc.API
	footage *footage
	people  map[fleet.User]*person

	stop context.CancelFunc
	work sync.WaitGroup
}

// person is one user who holds calls, one after the other.
type person struct {
	*Manager

	phone *phone.Phone
	inbox chan app.Frame
	last  time.Time // when the last call ended, if it ended as planned
}

// New starts the calls for the phones that take part in calls. The numbers of
// the track decide when.
func New(w *phone.World, o Options, track Track, phones []*phone.Phone) (*Manager, error) {
	lksdk.SetLogger(logger.GetDiscardLogger())
	media := &webrtc.MediaEngine{}
	for _, c := range []webrtc.RTPCodecParameters{
		{RTPCodecCapability: webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeOpus, ClockRate: 48000, Channels: 2, SDPFmtpLine: "minptime=10;useinbandfec=1"}, PayloadType: 111},
		{RTPCodecCapability: webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeVP8, ClockRate: 90000}, PayloadType: 96},
	} {
		kind := webrtc.RTPCodecTypeAudio
		if c.ClockRate == 90000 {
			kind = webrtc.RTPCodecTypeVideo
		}
		if err := media.RegisterCodec(c, kind); err != nil {
			return nil, fmt.Errorf("calls: %w", err)
		}
	}
	// Lost packets are not asked for again, so that the loss is that of the
	// network.
	registry := &interceptor.Registry{}
	if err := webrtc.ConfigureRTCPReports(registry); err != nil {
		return nil, fmt.Errorf("calls: %w", err)
	}
	var s webrtc.SettingEngine
	own := ownAddress(w.Backend.Gateways[0])
	s.SetNetworkTypes([]webrtc.NetworkType{webrtc.NetworkTypeUDP4})
	s.SetICEMulticastDNSMode(ice.MulticastDNSModeDisabled)
	s.SetIncludeLoopbackCandidate(own.IsLoopback())
	// If all is on one computer, its other addresses are offered too: a TURN
	// server does not relay to 127.0.0.1.
	s.SetIPFilter(func(ip net.IP) bool { return ip.Equal(own) || own.IsLoopback() })
	s.SetICETimeouts(5*time.Second, 10*time.Second, 2*time.Second)
	// The library would wait up to two seconds for a better way than a relay. A
	// phone that may only use the relay does not wait.
	s.SetSrflxAcceptanceMinWait(0)
	s.SetPrflxAcceptanceMinWait(0)
	s.SetRelayAcceptanceMinWait(0)

	m := &Manager{
		world: w, opts: o, track: track, footage: newFootage(), people: map[fleet.User]*person{},
		api: webrtc.NewAPI(webrtc.WithMediaEngine(media), webrtc.WithInterceptorRegistry(registry), webrtc.WithSettingEngine(s)),
	}
	ctx, stop := context.WithCancel(context.Background())
	m.stop = stop
	shape := w.Shape
	for _, ph := range phones {
		job, n := jobOf(shape, ph.User)
		if job == idle {
			continue
		}
		p := &person{Manager: m, phone: ph, inbox: make(chan app.Frame, inboxSize)}
		m.people[ph.User] = p
		switch job {
		case meets:
			m.work.Go(func() { p.meet(ctx, n/plan.GroupCallPeople, n%plan.GroupCallPeople == 0) })
		case answers:
			m.work.Go(func() { p.answer(ctx) })
		case probes:
			m.work.Go(func() { p.probe(ctx) })
		default:
			m.work.Go(func() { p.dial(ctx, n) })
		}
	}
	return m, nil
}

// job is what somebody does with calls.
type job int

const (
	idle    job = iota
	probes      // is the first user, who calls the second one at fixed times
	dials       // calls the other person of a pair
	answers     // is that other person
	meets       // is in a group call
)

// jobOf is the job of a user, and the number of the pair, or the place in all
// rooms. Each user belongs to one worker, so each call is made once.
func jobOf(s fleet.Shape, user fleet.User) (what job, n int) {
	switch u, rooms := int(user), 2+2*s.Pairs; {
	case u >= s.Callers():
		return idle, 0
	case u >= rooms:
		return meets, u - rooms
	case u%2 == 1:
		return answers, u/2 - 1
	case u == 0:
		return probes, 0
	default:
		return dials, u/2 - 1
	}
}

// ownAddress is the address of this machine that leads to the backend. No
// packet is sent to find it.
func ownAddress(gateway string) net.IP {
	host := "127.0.0.1"
	if u, err := url.Parse(gateway); err == nil && u.Hostname() != "" {
		host = u.Hostname()
	}
	c, err := net.Dial("udp4", net.JoinHostPort(host, "9"))
	if err != nil {
		return net.IPv4(127, 0, 0, 1)
	}
	defer func() { _ = c.Close() }()
	if a, ok := c.LocalAddr().(*net.UDPAddr); ok {
		return a.IP
	}
	return net.IPv4(127, 0, 0, 1)
}

// Close hangs up all calls.
func (m *Manager) Close() {
	m.stop()
	m.work.Wait()
}

// Frame takes a frame about a call for one of the phones. It never waits.
func (m *Manager) Frame(ph *phone.Phone, f app.Frame) {
	p := m.people[ph.User]
	if p == nil {
		return
	}
	select {
	case p.inbox <- f:
	default:
		m.count("call_frames_lost")
	}
}

func (m *Manager) count(name string) { m.world.Stats.Count(time.Now(), name, 1) }

// active adds the time since the last look to the time that calls were held.
func (m *Manager) active(kind fleet.Cohort, since, now time.Time) time.Time {
	ms := now.Sub(since).Milliseconds()
	m.world.Stats.Count(now, "call_active_ms_"+string(kind), ms)
	return since.Add(time.Duration(ms) * time.Millisecond)
}

// failed notes that a call never became good, dropped that a good one ended too
// early.
func (m *Manager) failed(kind fleet.Cohort, why string) {
	m.count("call_failed_" + string(kind))
	m.count("call_failed_" + string(kind) + "_" + why)
}

func (m *Manager) dropped(kind fleet.Cohort, why string) {
	m.count("call_dropped_" + string(kind))
	m.count("call_dropped_" + string(kind) + "_" + why)
}

// hears notes that a call has sound on both sides, some time after it began.
// last is when the call before it ended, if that ended as planned.
func (p *person) hears(kind fleet.Cohort, last, began, now time.Time) {
	p.world.Stats.Time("call_setup_"+string(kind), began, now)
	if now.Sub(began) > goodSetup {
		p.failed(kind, "slow")
		return
	}
	p.count("call_ok_" + string(kind))
	// The way from one call to the next is a part of the plan. It has goals of
	// its own, so it must not look like a call that is missing.
	if !last.IsZero() {
		began = last
	}
	change := min(now.Sub(began), Pause+goodSetup+time.Second)
	p.world.Stats.Count(now, "call_change_ms_"+string(kind), change.Milliseconds())
}

// ended notes that a call is over as planned.
func (p *person) ended(kind fleet.Cohort, now time.Time, wanted func() bool) {
	p.count("call_ended_" + string(kind))
	if wanted() {
		p.last = now
	}
}

func sleep(ctx context.Context, d time.Duration) bool {
	select {
	case <-ctx.Done():
		return false
	case <-time.After(d):
		return true
	}
}

// until waits for a condition. It is false when the calls have ended.
func until(ctx context.Context, ok func() bool) bool {
	for !ok() {
		if !sleep(ctx, lookEvery) {
			return false
		}
	}
	return ctx.Err() == nil
}

// event has the fields of all call frames.
type event struct {
	CallID  string   `json:"call_id"`
	Chat    app.Chat `json:"chat"`
	Video   bool     `json:"video"`
	Reason  string   `json:"reason"`
	Result  string   `json:"result"`
	Payload signal   `json:"payload"`
	Access  *access  `json:"access"`
}

type access struct {
	ICE *struct {
		Servers []struct {
			URLs       []string   `json:"urls"`
			Username   string     `json:"username"`
			Credential app.Secret `json:"credential"`
		} `json:"servers"`
	} `json:"ice"`
	LiveKit *struct {
		URL   string     `json:"url"`
		Token app.Secret `json:"token"`
	} `json:"livekit"`
}

func read(f app.Frame) event {
	var e event
	_ = json.Unmarshal(f.Data, &e) // what is missing leads to a failed call
	return e
}

func (p *person) ask(ctx context.Context, kind string, data map[string]any) (event, error) {
	ctx, cancel := context.WithTimeout(ctx, askLimit)
	defer cancel()
	f, err := p.phone.Request(ctx, kind, data)
	if err != nil {
		return event{}, err
	}
	return read(f), nil
}

func (p *person) hangUp(ctx context.Context, id string) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	_, _ = p.phone.Request(ctx, "call.hangup", map[string]any{"call_id": id}) // the other side may have been faster
}

func (p *person) other() fleet.User { return p.phone.User ^ 1 }

// dial calls the other person of the pair again and again, as long as the plan
// has a call in this slot.
func (p *person) dial(ctx context.Context, slot int) {
	wanted := func() bool { return p.track.Level(time.Now()).PairCalls > slot }
	kind := fleet.CohortOf(slot, p.opts.Relay != NoRelay, p.opts.Video)
	for until(ctx, func() bool { return wanted() && p.phone.Online() }) {
		if err := p.call(ctx, kind, shortest+rand.N(longest-shortest), wanted); err != nil {
			if !sleep(ctx, afterError/2+rand.N(afterError)) {
				return
			}
			continue
		}
		if !sleep(ctx, rand.N(Pause)) {
			return
		}
	}
}

// probes are the calls of the first two users: a minute with sound, a minute
// with pictures, and later a short one every five minutes.
func probeAt(n int) (after, length time.Duration, kind fleet.Cohort) {
	switch {
	case n == 0:
		return time.Minute, 58 * time.Second, fleet.PairAudio
	case n == 1:
		return 2 * time.Minute, 58 * time.Second, fleet.PairVideo
	case n%2 == 0:
		return time.Duration(n-1)*5*time.Minute + 30*time.Second, 30 * time.Second, fleet.PairAudio
	default:
		return time.Duration(n-1)*5*time.Minute + 30*time.Second, 30 * time.Second, fleet.PairVideo
	}
}

// Probes are the kinds of calls for which the first two users have time in a run
// of this length.
func Probes(length time.Duration, video bool) (kinds []fleet.Cohort) {
	for n := range 2 {
		if after, lasts, kind := probeAt(n); after+lasts <= length && (video || kind != fleet.PairVideo) {
			kinds = append(kinds, kind)
		}
	}
	return kinds
}

func (p *person) probe(ctx context.Context) {
	for n := 0; ; n++ {
		after, length, kind := probeAt(n)
		if kind == fleet.PairVideo && !p.opts.Video {
			kind = fleet.PairAudio
		}
		at := p.world.Start.Add(after)
		if time.Since(at) > length {
			continue
		}
		if !sleep(ctx, time.Until(at)) {
			return
		}
		if p.phone.Online() {
			_ = p.call(ctx, kind, length, func() bool { return true }) // is in the numbers
		}
	}
}

var errCall = errors.New("the call has failed")

// refusal is what the backend says instead of "ok".
type refusal string

func (r refusal) Error() string  { return "the backend says " + string(r) }
func (r refusal) Reason() string { return string(r) } // for phone.Reason

// crew runs goroutines and waits for them. After the wait has begun, it starts
// no more: the library can still report a stream while a call ends.
type crew struct {
	mu     sync.Mutex
	closed bool
	work   sync.WaitGroup
}

func (c *crew) Go(f func()) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.closed {
		c.work.Go(f)
	}
}

func (c *crew) Wait() {
	c.mu.Lock()
	c.closed = true
	c.mu.Unlock()
	c.work.Wait()
}

func isVideo(k fleet.Cohort) bool {
	return k == fleet.DirectVideo || k == fleet.RelayVideo || k == fleet.PairVideo || k == fleet.GroupVideo
}

func isRelayed(k fleet.Cohort) bool { return k == fleet.RelayAudio || k == fleet.RelayVideo }

// call makes one call to the other person of the pair and keeps it for a time.
func (p *person) call(ctx context.Context, kind fleet.Cohort, length time.Duration, wanted func() bool) error {
	for len(p.inbox) > 0 { // about calls that are over
		<-p.inbox
	}
	id, began, last := app.NewID(), time.Now(), p.last
	p.last = time.Time{}
	p.count("call_tried_" + string(kind))
	started, err := p.ask(ctx, "call.start", map[string]any{"call_id": id, "chat": app.Direct(p.world.UserID(p.other())), "video": isVideo(kind)})
	if err == nil && started.Result != "ok" {
		err = refusal(started.Result)
	}
	if err != nil {
		p.failed(kind, "start_"+phone.Reason(err))
		return errCall
	}
	defer p.hangUp(ctx, id)

	var l *line
	defer func() { l.close() }()
	limit := time.NewTimer(setupLimit)
	defer limit.Stop()
	look := time.NewTicker(lookFirst)
	defer look.Stop()
	var talking, counted time.Time     // since when sound comes on both sides
	broken := func(why string) error { // before or after the call was good
		if talking.IsZero() {
			p.failed(kind, why)
		} else {
			p.dropped(kind, why)
		}
		return errCall
	}
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-limit.C:
			if talking.IsZero() {
				why := "no_answer"
				if l != nil {
					why = "no_media"
				}
				return broken(why)
			}
		case f := <-p.inbox:
			e := read(f)
			if e.CallID != id {
				continue
			}
			switch f.Type {
			case "call.ringing":
				p.world.Stats.Time("call_ring", began, time.Now())
			case "call.accepted":
				if l, err = p.connect(ctx, id, kind, started.Access, true); err == nil {
					err = l.offer()
				}
			case "call.signal":
				err = l.signal(e.Payload)
			case "call.stopped":
				return broken("stopped_" + e.Reason)
			}
			if err != nil {
				return broken("webrtc")
			}
		case now := <-look.C:
			switch {
			case l == nil:
			case talking.IsZero() && l.bothHear():
				talking, counted = now, now
				if isRelayed(kind) && !l.relayed() {
					p.failed(kind, "not_relayed")
					return errCall
				}
				l.media.start(now)
				look.Reset(lookEvery)
				p.hears(kind, last, began, now)
			case talking.IsZero():
			case l.broken.Load():
				return broken("connection")
			case l.media.stopped(now, isVideo(kind)):
				return broken("silence")
			default:
				counted = p.active(kind, counted, now)
				if now.Sub(talking) > length || !wanted() {
					p.ended(kind, now, wanted)
					return nil
				}
			}
		}
	}
}

// answer waits for calls and takes them.
func (p *person) answer(ctx context.Context) {
	var l *line
	var id string
	defer func() { l.close() }()
	for {
		select {
		case <-ctx.Done():
			return
		case f := <-p.inbox:
			e := read(f)
			switch {
			case f.Type == "call.incoming":
				l.close()
				l, id = p.accept(ctx, e), e.CallID
			case e.CallID != id:
			case f.Type == "call.stopped":
				l.close()
				l = nil
			case f.Type == "call.signal" && l != nil:
				if l.signal(e.Payload) != nil {
					p.count("call_answer_failed")
				}
			}
		}
	}
}

func (p *person) accept(ctx context.Context, e event) *line {
	kind := fleet.CohortOf(int(p.phone.User)/2-1, p.opts.Relay != NoRelay, p.opts.Video)
	if p.phone.User == 1 {
		if kind = fleet.PairAudio; e.Video {
			kind = fleet.PairVideo
		}
	}
	p.phone.Tell("call.ringing", map[string]any{"call_id": e.CallID})
	if !sleep(ctx, reaction) {
		return nil
	}
	joined, err := p.ask(ctx, "call.accept", map[string]any{"call_id": e.CallID})
	if err != nil || joined.Result != "ok" {
		p.count("call_answer_failed")
		return nil
	}
	l, err := p.connect(ctx, e.CallID, kind, joined.Access, false)
	if err != nil {
		p.count("call_answer_failed")
		return nil
	}
	return l
}
