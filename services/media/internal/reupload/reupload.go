// Package reupload lets a website ask the user's phone for a file that is no
// longer on the server.
package reupload

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/google/uuid"

	connectionv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/connection/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/media/internal/media"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/media/internal/postgres"
)

const keepFor = 24 * time.Hour

// Devices lists the active devices of a user.
type Devices interface {
	Active(ctx context.Context, u media.UserID) ([]media.Device, error)
}

// Notifier sends an event to a device and says whether it was connected.
type Notifier interface {
	Reach(ctx context.Context, u media.UserID, d media.DeviceID, e *connectionv1.ServerEvent) (reached bool, err error)
}

// Deps are what the service needs.
type Deps struct {
	DB       *postgres.DB
	Devices  Devices
	Notifier Notifier
	Log      *slog.Logger
	Now      func() time.Time
}

// Service has the flow for old files.
type Service struct{ Deps }

// NewService makes it.
func NewService(d Deps) *Service { return &Service{d} }

var errNone = media.Refuse(media.NotFound, "There is no such request.")

// Ask asks the phone to upload a file again. A repeat asks again with the same
// id, so the phone uploads only once.
func (s *Service) Ask(ctx context.Context, c media.Caller, file media.FileID, message media.MessageID) (media.RequestID, error) {
	if c.Kind != media.Web {
		return media.RequestID{}, media.Refuse(media.Forbidden, "Only a website can do this.")
	}
	id, err := media.NewID[media.RequestID]()
	if err != nil {
		return id, err
	}
	// Stored first: the phone may answer before this function goes on.
	r, err := s.DB.AskAgain(ctx, postgres.Reupload{ID: id, User: c.User, To: c.Device, File: file, Message: message}, s.Now())
	if err != nil {
		return id, err
	}
	phone, err := s.phone(ctx, c.User)
	if err != nil {
		return id, err
	}
	reached := false
	if phone != nil {
		reached, err = s.Notifier.Reach(ctx, c.User, phone.ID, &connectionv1.ServerEvent{Event: &connectionv1.ServerEvent_MediaRequested{
			MediaRequested: &connectionv1.MediaRequested{RequestId: r.ID.String(), FileId: file.String(), MessageId: message.String()},
		}})
		if err != nil {
			return id, err
		}
	}
	if !reached {
		return id, media.Refuse(media.PhoneOffline, "Open the app on your phone and try again.")
	}
	return r.ID, nil
}

// phone finds the phone with the old files. While a new phone copies the chats
// there are two; the files are on the older one.
func (s *Service) phone(ctx context.Context, u media.UserID) (*media.Device, error) {
	active, err := s.Devices.Active(ctx, u)
	if err != nil {
		return nil, err
	}
	var found *media.Device
	for i, d := range active {
		if d.Kind == media.Phone && (found == nil || d.LinkedAt.Before(found.LinkedAt)) {
			found = &active[i]
		}
	}
	return found, nil
}

// State of a request.
type State string

const (
	Waiting State = "waiting"
	Ready   State = "ready"
	Failed  State = "failed" // the phone no longer has the file
)

func stateOf(r postgres.Reupload) (State, *media.FileID) {
	switch {
	case r.Answer == nil:
		return Waiting, nil
	case r.Answer.UUID == uuid.Nil:
		return Failed, nil
	}
	return Ready, r.Answer
}

// State reads a request of the caller's account. file is set when it is ready.
func (s *Service) State(ctx context.Context, c media.Caller, id media.RequestID) (state State, file *media.FileID, err error) {
	r, err := s.request(ctx, c, id)
	if err != nil {
		return "", nil, err
	}
	state, file = stateOf(r)
	return state, file, nil
}

func (s *Service) request(ctx context.Context, c media.Caller, id media.RequestID) (postgres.Reupload, error) {
	r, err := s.DB.Request(ctx, c.User, id)
	if errors.Is(err, postgres.ErrNotFound) {
		return r, errNone
	}
	return r, err
}

// Answer stores what the phone has uploaded, or nil, and tells the website. The
// first answer stays.
func (s *Service) Answer(ctx context.Context, c media.Caller, id media.RequestID, file *media.FileID) error {
	if c.Kind != media.Phone {
		return media.Refuse(media.PhoneOnly, "Only the phone can do this.")
	}
	if _, err := s.request(ctx, c, id); err != nil {
		return err
	}
	if file != nil {
		f, err := s.DB.File(ctx, *file)
		if err != nil && !errors.Is(err, postgres.ErrNotFound) {
			return err
		}
		if err != nil || f.Owner != c.User || f.State != media.Ready {
			return media.Refuse(media.Invalid, "file_id must be a complete upload of yours.")
		}
	}
	if err := s.DB.AnswerRequest(ctx, id, file); err != nil {
		return err
	}
	r, err := s.request(ctx, c, id)
	if err != nil {
		return err
	}
	ready := &connectionv1.MediaReady{RequestId: id.String()}
	if _, stored := stateOf(r); stored != nil {
		ready.FileId = stored.String()
	}
	// The website can also ask for the state, so a lost event does no harm.
	if _, err := s.Notifier.Reach(ctx, c.User, r.To, &connectionv1.ServerEvent{
		Event: &connectionv1.ServerEvent_MediaReady{MediaReady: ready}}); err != nil {
		s.Log.WarnContext(ctx, "website not told about its file", "err", err)
	}
	return nil
}

// Clean forgets old requests.
func (s *Service) Clean(ctx context.Context) error {
	return s.DB.DeleteRequests(ctx, s.Now().Add(-keepFor))
}
