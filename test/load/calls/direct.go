package calls

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pion/webrtc/v4"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/fleet"
)

// signal is what the two devices tell each other through the backend. It has one
// of the three.
type signal struct {
	SDP       *webrtc.SessionDescription `json:"sdp,omitempty"`
	Candidate *webrtc.ICECandidateInit   `json:"candidate,omitempty"`
	// Heard says that this side gets sound, and pictures if there are any.
	Heard bool `json:"heard,omitempty"`
}

// line is one end of a direct call. All its methods accept nil: a call that has
// not come that far.
type line struct {
	owner *person
	id    string
	pc    *webrtc.PeerConnection
	stop  context.CancelFunc
	work  crew

	streams int // that must arrive
	mu      sync.Mutex
	early   []webrtc.ICECandidateInit // before the description of the other side
	heard   int

	otherHears atomic.Bool
	broken     atomic.Bool
	media      pulse
}

// connect prepares the connection. The caller must use the relay for a relayed
// call, and the other side too if the options say so.
func (p *person) connect(ctx context.Context, id string, kind fleet.Cohort, a *access, caller bool) (*line, error) {
	var c webrtc.Configuration
	if len(p.opts.Direct) > 0 {
		c.ICEServers = []webrtc.ICEServer{{URLs: p.opts.Direct}}
	}
	if isRelayed(kind) && (caller || p.opts.Relay == RelayBoth) {
		if a == nil || a.ICE == nil || len(a.ICE.Servers) == 0 {
			return nil, errors.New("the backend gives no access to a relay")
		}
		c.ICEServers, c.ICETransportPolicy = nil, webrtc.ICETransportPolicyRelay
		for _, s := range a.ICE.Servers {
			c.ICEServers = append(c.ICEServers, webrtc.ICEServer{URLs: s.URLs, Username: s.Username, Credential: string(s.Credential)})
		}
	}
	pc, err := p.api.NewPeerConnection(c)
	if err != nil {
		return nil, fmt.Errorf("call: %w", err)
	}
	l := &line{owner: p, id: id, pc: pc, streams: 1}
	if isVideo(kind) {
		l.streams = 2
	}
	ctx, l.stop = context.WithCancel(ctx)
	pc.OnICECandidate(func(found *webrtc.ICECandidate) {
		if found != nil {
			candidate := found.ToJSON()
			l.tell(signal{Candidate: &candidate})
		}
	})
	pc.OnConnectionStateChange(func(s webrtc.PeerConnectionState) {
		if s == webrtc.PeerConnectionStateFailed || s == webrtc.PeerConnectionStateClosed {
			l.broken.Store(true)
		}
	})
	pc.OnTrack(func(t *webrtc.TrackRemote, _ *webrtc.RTPReceiver) {
		l.work.Go(func() {
			listen(remote{t}, t.Codec().ClockRate, string(kind), p.world.Stats, l.hear, func(now time.Time) { l.media.beat(t.Kind(), now) })
		})
	})
	tracks, err := newTracks(isVideo(kind))
	if err != nil {
		l.close()
		return nil, fmt.Errorf("call: %w", err)
	}
	for _, t := range tracks {
		sender, err := pc.AddTrack(t)
		if err != nil {
			l.close()
			return nil, fmt.Errorf("call: %w", err)
		}
		l.work.Go(func() { // the reports of the other side must be read
			for buffer := make([]byte, 1500); ; {
				if _, _, err := sender.Read(buffer); err != nil {
					return
				}
			}
		})
	}
	p.footage.send(ctx, tracks, l.work.Go)
	return l, nil
}

func (l *line) tell(s signal) {
	l.owner.phone.Tell("call.signal", map[string]any{"call_id": l.id, "payload": s})
}

// hear is called once for each stream, when it begins.
func (l *line) hear() {
	l.mu.Lock()
	l.heard++
	all := l.heard == l.streams
	l.mu.Unlock()
	if all {
		l.tell(signal{Heard: true})
	}
}

func (l *line) bothHear() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.heard >= l.streams && l.otherHears.Load()
}

// relayed reports whether the media goes through a TURN server.
func (l *line) relayed() bool {
	for _, s := range l.pc.GetSenders() {
		if s.Transport() == nil {
			continue
		}
		pair, err := s.Transport().ICETransport().GetSelectedCandidatePair()
		return err == nil && pair != nil && (pair.Local.Typ == webrtc.ICECandidateTypeRelay || pair.Remote.Typ == webrtc.ICECandidateTypeRelay)
	}
	return false
}

func (l *line) offer() error {
	sdp, err := l.pc.CreateOffer(nil)
	if err != nil {
		return fmt.Errorf("offer: %w", err)
	}
	l.tell(signal{SDP: &sdp})
	if err := l.pc.SetLocalDescription(sdp); err != nil {
		return fmt.Errorf("offer: %w", err)
	}
	return nil
}

// signal takes what the other side has sent.
func (l *line) signal(s signal) error {
	if l == nil {
		return nil // of the call before
	}
	switch {
	case s.Heard:
		l.otherHears.Store(true)
	case s.Candidate != nil:
		if l.pc.RemoteDescription() == nil {
			l.early = append(l.early, *s.Candidate)
			return nil
		}
		return l.pc.AddICECandidate(*s.Candidate)
	case s.SDP != nil:
		if err := l.pc.SetRemoteDescription(*s.SDP); err != nil {
			return fmt.Errorf("description: %w", err)
		}
		if s.SDP.Type == webrtc.SDPTypeOffer {
			sdp, err := l.pc.CreateAnswer(nil)
			if err != nil {
				return fmt.Errorf("answer: %w", err)
			}
			l.tell(signal{SDP: &sdp})
			if err := l.pc.SetLocalDescription(sdp); err != nil {
				return fmt.Errorf("answer: %w", err)
			}
		}
		for _, c := range l.early {
			if err := l.pc.AddICECandidate(c); err != nil {
				return fmt.Errorf("candidate: %w", err)
			}
		}
		l.early = nil
	}
	return nil
}

func (l *line) close() {
	if l == nil {
		return
	}
	l.stop()
	_ = l.pc.Close() // the call is over in any case
	l.work.Wait()
}
