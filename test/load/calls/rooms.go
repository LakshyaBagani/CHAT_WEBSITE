package calls

import (
	"context"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	lksdk "github.com/livekit/server-sdk-go/v2"
	"github.com/pion/webrtc/v4"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/e2e/app"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/fleet"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/phone"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
)

const waitForRing = 5 * time.Second

// meet takes part in the group call of a room as long as the plan has one.
// Everybody leaves after some minutes and comes back at once, so that there are
// always people who join a running call.
func (p *person) meet(ctx context.Context, room int, host bool) {
	kind := fleet.RoomCohort(room, p.opts.Video)
	chat := app.Group(p.world.GroupID(p.world.Shape.GroupOf(fleet.RoomGroup, room)))
	wanted := func() bool { return p.track.Level(time.Now()).GroupRooms > room }
	id := ""
	for until(ctx, func() bool { return wanted() && p.phone.Online() }) {
		if id == "" && !host {
			id = p.ringing(ctx, waitForRing)
		}
		next, err := p.attend(ctx, id, chat, kind, shortest+rand.N(longest-shortest), wanted)
		if id = next; !wanted() {
			id = "" // the next call in this group is a new one
		}
		if err != nil {
			id = ""
			if !sleep(ctx, afterError/2+rand.N(afterError)) {
				return
			}
		}
	}
}

// ringing waits for a call. It returns "" if none comes.
func (p *person) ringing(ctx context.Context, longest time.Duration) string {
	end := time.NewTimer(longest)
	defer end.Stop()
	for {
		select {
		case <-ctx.Done():
			return ""
		case <-end.C:
			return ""
		case f := <-p.inbox:
			if e := read(f); f.Type == "call.incoming" {
				p.phone.Tell("call.ringing", map[string]any{"call_id": e.CallID})
				sleep(ctx, reaction)
				return e.CallID
			}
		}
	}
}

// enter starts the call of a group, or joins the one that is running.
func (p *person) enter(ctx context.Context, id string, chat app.Chat, video bool) (event, string, error) {
	if id == "" {
		id = app.NewID()
		e, err := p.ask(ctx, "call.start", map[string]any{"call_id": id, "chat": chat, "video": video})
		if err != nil || e.Result == "ok" {
			return e, id, err
		}
		if e.Result != "already_running" {
			return e, "", refusal("start_" + e.Result)
		}
		id = e.CallID
	}
	e, err := p.ask(ctx, "call.join", map[string]any{"call_id": id})
	if err == nil && e.Result != "ok" {
		err = refusal("join_" + e.Result)
	}
	return e, id, err
}

// attend is one stay of one person in a group call.
func (p *person) attend(ctx context.Context, id string, chat app.Chat, kind fleet.Cohort, length time.Duration, wanted func() bool) (string, error) {
	began, last := time.Now(), p.last
	p.last = time.Time{}
	p.count("call_tried_" + string(kind))
	e, id, err := p.enter(ctx, id, chat, isVideo(kind))
	if err == nil && (e.Access == nil || e.Access.LiveKit == nil) {
		err = refusal("no_access")
	}
	if err != nil {
		p.failed(kind, phone.Reason(err))
		return id, errCall
	}
	defer p.hangUp(ctx, id)

	s := &seat{person: p, kind: kind, from: map[string]bool{}}
	inside, stop := context.WithCancel(ctx)
	s.stop = stop
	defer s.close()
	if err := s.sit(inside, e.Access.LiveKit.URL, string(e.Access.LiveKit.Token)); err != nil {
		p.failed(kind, "livekit")
		return id, errCall
	}
	look := time.NewTicker(lookFirst)
	defer look.Stop()
	var talking, counted time.Time
	for {
		select {
		case <-ctx.Done():
			return id, nil
		case f := <-p.inbox:
			if stopped := read(f); f.Type == "call.stopped" && stopped.CallID == id && stopped.Reason != "answered_elsewhere" {
				if talking.IsZero() {
					p.failed(kind, "stopped_"+stopped.Reason)
				} else {
					p.dropped(kind, "stopped_"+stopped.Reason)
				}
				return "", errCall
			}
		case now := <-look.C:
			switch {
			case talking.IsZero() && s.hears():
				talking, counted = now, now
				s.media.start(now)
				look.Reset(lookEvery)
				p.hears(kind, last, began, now)
			case talking.IsZero():
				if now.Sub(began) > setupLimit {
					p.failed(kind, "no_media")
					return id, errCall
				}
			case s.gone.Load():
				p.dropped(kind, "connection")
				return id, errCall
			case s.media.stopped(now, isVideo(kind)):
				p.dropped(kind, "silence")
				return id, errCall
			default:
				counted = p.active(kind, counted, now)
				if now.Sub(talking) > length || !wanted() {
					p.ended(kind, now, wanted)
					return id, nil
				}
			}
		}
	}
}

// seat is one person in a LiveKit room.
type seat struct {
	*person

	kind  fleet.Cohort
	room  *lksdk.Room
	stop  context.CancelFunc
	work  crew
	gone  atomic.Bool
	media pulse

	mu   sync.Mutex
	from map[string]bool // the others whose sound arrives
}

func (s *seat) sit(ctx context.Context, address, token string) error {
	room, err := lksdk.ConnectToRoomWithToken(address, token, &lksdk.RoomCallback{
		OnDisconnected: func() { s.gone.Store(true) },
		ParticipantCallback: lksdk.ParticipantCallback{
			OnTrackSubscribed: func(t *webrtc.TrackRemote, _ *lksdk.RemoteTrackPublication, who *lksdk.RemoteParticipant) {
				s.work.Go(func() {
					heard := func() {
						if t.Kind() == webrtc.RTPCodecTypeAudio {
							s.mu.Lock()
							defer s.mu.Unlock()
							s.from[who.Identity()] = true
						}
					}
					listen(remote{t}, t.Codec().ClockRate, string(s.kind), s.world.Stats, heard, func(now time.Time) { s.media.beat(t.Kind(), now) })
				})
			},
		},
	}, lksdk.WithAutoSubscribe(true), lksdk.WithConnectTimeout(askLimit), lksdk.WithDisableRegionDiscovery())
	if err != nil {
		return err
	}
	s.room = room
	tracks, err := newTracks(isVideo(s.kind))
	if err != nil {
		return err
	}
	for _, t := range tracks {
		if _, err := room.LocalParticipant.PublishTrack(t, &lksdk.TrackPublicationOptions{Name: t.ID(), VideoWidth: width, VideoHeight: height}); err != nil {
			return err
		}
	}
	s.footage.send(ctx, tracks, s.work.Go)
	return nil
}

// hears is true when the sound of everybody else arrives.
func (s *seat) hears() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.from) >= plan.GroupCallPeople-1
}

func (s *seat) close() {
	s.stop()
	if s.room != nil {
		s.room.Disconnect()
	}
	s.work.Wait()
}
