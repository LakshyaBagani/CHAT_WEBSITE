package clients

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/google/uuid"
	"github.com/livekit/protocol/auth"
	"github.com/livekit/protocol/livekit"
	"github.com/twitchtv/twirp"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/call/internal/call"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
)

// adminTokenLife is for the tokens of this service's own requests.
const adminTokenLife = time.Minute

// LiveKit is the media server for group calls. The room of a call has the id of
// the call as its name, and people are known by their user id.
type LiveKit struct {
	api       livekit.RoomService
	publicURL string
	key       string
	secret    logging.Secret
	guard     *guard
	measure   func(ctx context.Context, dependency, operation string) (done func(error))
}

// LiveKitOptions say where the media server is.
type LiveKitOptions struct {
	URL       string // for this service, like http://livekit:7880
	PublicURL string // for the apps, like ws://localhost:17880
	Key       string
	Secret    logging.Secret
}

// NewLiveKit makes the client.
func NewLiveKit(o LiveKitOptions, setBreaker func(string, bool), measure func(ctx context.Context, dependency, operation string) (done func(error))) *LiveKit {
	return &LiveKit{
		api:       livekit.NewRoomServiceProtobufClient(o.URL, &http.Client{Timeout: usual.total}),
		publicURL: o.PublicURL, key: o.Key, secret: o.Secret,
		guard:   newGuard("livekit", func(open bool) { setBreaker("livekit", open) }),
		measure: measure,
	}
}

func (l *LiveKit) do(ctx context.Context, operation string, grant auth.VideoGrant, f func(context.Context) error) error {
	token, err := auth.NewAccessToken(l.key, l.secret.Reveal()).SetVideoGrant(&grant).SetValidFor(adminTokenLife).ToJWT()
	if err != nil {
		return fmt.Errorf("livekit: %s: sign: %w", operation, err)
	}
	ctx, err = twirp.WithHTTPRequestHeaders(ctx, http.Header{"Authorization": {"Bearer " + token}})
	if err != nil {
		return fmt.Errorf("livekit: %s: %w", operation, err)
	}
	err = retry(ctx, usual, pause, func(ctx context.Context) error {
		return l.guard.try(ctx, usual.try, func(ctx context.Context) error {
			done := l.measure(ctx, "livekit", operation)
			err := statusOfTwirp(f(ctx))
			if status.Code(err) == codes.NotFound {
				done(nil) // an answer
			} else {
				done(err)
			}
			return err
		})
	})
	if err != nil {
		return fmt.Errorf("livekit: %s: %w", operation, err)
	}
	return nil
}

// statusOfTwirp gives errors the codes that the guard understands.
func statusOfTwirp(err error) error {
	var answer twirp.Error
	switch {
	case err == nil:
		return nil
	case errors.Is(err, context.DeadlineExceeded):
		return status.Error(codes.DeadlineExceeded, "no answer in time")
	case errors.Is(err, context.Canceled):
		return status.Error(codes.Canceled, "canceled")
	case !errors.As(err, &answer):
		return status.Error(codes.Unavailable, err.Error())
	}
	switch answer.Code() {
	case twirp.NotFound:
		return status.Error(codes.NotFound, answer.Msg())
	case twirp.DeadlineExceeded:
		return status.Error(codes.DeadlineExceeded, answer.Msg())
	case twirp.ResourceExhausted:
		return status.Error(codes.ResourceExhausted, answer.Msg())
	case twirp.Unauthenticated, twirp.PermissionDenied:
		return status.Error(codes.PermissionDenied, answer.Msg())
	case twirp.InvalidArgument, twirp.Malformed:
		return status.Error(codes.InvalidArgument, answer.Msg())
	}
	return status.Error(codes.Unavailable, answer.Msg()) // also when nothing answers
}

func (l *LiveKit) Ensure(ctx context.Context, id call.ID, maxPeople int) error {
	return l.do(ctx, "create_room", auth.VideoGrant{RoomCreate: true}, func(ctx context.Context) error {
		_, err := l.api.CreateRoom(ctx, &livekit.CreateRoomRequest{Name: id.String(), MaxParticipants: uint32(maxPeople)})
		return err
	})
}

// Token gives the right to join one room, to send audio and video there and to
// receive those of the others. Nothing else.
func (l *LiveKit) Token(id call.ID, u call.UserID, ttl time.Duration) (call.LiveKit, error) {
	yes, no := true, false
	token, err := auth.NewAccessToken(l.key, l.secret.Reveal()).SetIdentity(u.String()).SetValidFor(ttl).
		SetVideoGrant(&auth.VideoGrant{RoomJoin: true, Room: id.String(),
			CanPublish: &yes, CanSubscribe: &yes, CanPublishData: &no, CanUpdateOwnMetadata: &no}).ToJWT()
	if err != nil {
		return call.LiveKit{}, fmt.Errorf("livekit: sign: %w", err)
	}
	return call.LiveKit{URL: l.publicURL, Token: logging.NewSecret(token)}, nil
}

// Remove also ends the tokens that the person got before now. LiveKit would by
// itself refuse those of the next minute as well, and with them somebody who
// comes back at once.
func (l *LiveKit) Remove(ctx context.Context, id call.ID, u call.UserID) error {
	err := l.do(ctx, "remove_participant", auth.VideoGrant{RoomAdmin: true, Room: id.String()}, func(ctx context.Context) error {
		_, err := l.api.RemoveParticipant(ctx, &livekit.RoomParticipantIdentity{
			Room: id.String(), Identity: u.String(), RevokeTokenTs: time.Now().Unix()})
		return err
	})
	if status.Code(err) == codes.NotFound {
		return nil
	}
	return err
}

func (l *LiveKit) People(ctx context.Context, id call.ID) (people []call.Participant, running bool, err error) {
	err = l.do(ctx, "list_rooms", auth.VideoGrant{RoomList: true}, func(ctx context.Context) error {
		resp, err := l.api.ListRooms(ctx, &livekit.ListRoomsRequest{Names: []string{id.String()}})
		running = len(resp.GetRooms()) > 0
		return err
	})
	if err != nil || !running {
		return nil, false, err
	}
	err = l.do(ctx, "list_participants", auth.VideoGrant{RoomAdmin: true, Room: id.String()}, func(ctx context.Context) error {
		resp, err := l.api.ListParticipants(ctx, &livekit.ListParticipantsRequest{Room: id.String()})
		people = nil
		for _, p := range resp.GetParticipants() {
			if v, ok := ReadParticipant(p); ok && p.GetState() == livekit.ParticipantInfo_ACTIVE {
				people = append(people, v)
			}
		}
		return err
	})
	return people, true, err
}

// ReadParticipant reads what the media server says about a person. ok is false
// for one who did not get their token from here.
func ReadParticipant(p *livekit.ParticipantInfo) (v call.Participant, ok bool) {
	user, err := uuid.Parse(p.GetIdentity())
	if err != nil || p.GetSid() == "" {
		return call.Participant{}, false
	}
	joined := time.UnixMilli(p.GetJoinedAtMs())
	if p.GetJoinedAtMs() == 0 {
		joined = time.Unix(p.GetJoinedAt(), 0)
	}
	return call.Participant{User: call.UserID(user), Session: p.GetSid(), Joined: joined}, true
}
