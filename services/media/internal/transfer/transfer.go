// Package transfer passes the chat history from the old phone to a new device
// of the same user. The parts lie in storage only until the new device has
// saved them.
package transfer

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"

	connectionv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/connection/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/media/internal/media"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/media/internal/metrics"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/media/internal/postgres"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/media/internal/storage"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
)

const (
	maxPart     = 100 << 20 // bytes
	maxWaiting  = 10        // parts in storage that the new device has not saved
	maxListed   = 100       // missing parts in one answer
	claimFor    = 5 * time.Minute
	secretBytes = 32
)

// Objects is the bucket for parts: a *storage.Bucket.
type Objects interface {
	PutURL(ctx context.Context, key string, size int64, ttl time.Duration) (logging.Secret, error)
	GetURL(ctx context.Context, key string, ttl time.Duration) (logging.Secret, error)
	Size(ctx context.Context, key string) (int64, error)
	Delete(ctx context.Context, key string) error
}

// Devices lists the active devices of a user.
type Devices interface {
	Active(ctx context.Context, u media.UserID) ([]media.Device, error)
}

// Notifier sends an event to a device, if it is connected.
type Notifier interface {
	Notify(ctx context.Context, u media.UserID, d media.DeviceID, e *connectionv1.ServerEvent) error
}

// Deps are what the service needs.
type Deps struct {
	DB       *postgres.DB
	Objects  Objects
	Devices  Devices
	Notifier Notifier
	URLTTL   time.Duration
	Metrics  *metrics.Metrics
	Log      *slog.Logger
	Now      func() time.Time
}

// Service has the flows for history transfers.
type Service struct{ Deps }

// NewService makes it.
func NewService(d Deps) *Service { return &Service{d} }

func objectKey(id media.TransferID, part int) string { return fmt.Sprintf("t/%s/%d", id, part) }

var (
	errNone      = media.Refuse(media.NotFound, "There is no such transfer.")
	errBadCode   = media.Refuse(media.NotFound, "This code is not valid any more.")
	errNoDevice  = media.Refuse(media.NotFound, "This device is not linked to your account.")
	errNotOpen   = media.Refuse(media.Conflict, "The transfer does not take parts now.")
	errPhoneOnly = media.Refuse(media.PhoneOnly, "Only the phone can do this.")
)

// notify tells a device what has changed. A lost frame does no harm, because
// the apps can ask for the state.
func (s *Service) notify(ctx context.Context, tr media.Transfer, to *media.DeviceID, state connectionv1.TransferState, part int) {
	if to == nil {
		return
	}
	err := s.Notifier.Notify(ctx, tr.User, *to, &connectionv1.ServerEvent{Event: &connectionv1.ServerEvent_Transfer{
		Transfer: &connectionv1.TransferUpdate{TransferId: tr.ID.String(), State: state, Part: int32(part)},
	}})
	if err != nil {
		s.Log.WarnContext(ctx, "transfer update not sent", "err", err)
	}
}

// checkDevice makes sure that a device of the user is active.
func (s *Service) checkDevice(ctx context.Context, u media.UserID, kinds map[media.DeviceID]media.DeviceKind) error {
	active, err := s.Devices.Active(ctx, u)
	if err != nil {
		return err
	}
	for id, kind := range kinds {
		if !slices.ContainsFunc(active, func(d media.Device) bool { return d.ID == id && d.Kind == kind }) {
			return errNoDevice
		}
	}
	return nil
}

// ToWebsite starts a transfer from the calling phone to a website of the same
// user. A repeat finds the same transfer.
func (s *Service) ToWebsite(ctx context.Context, c media.Caller, to media.DeviceID) (media.Transfer, error) {
	if c.Kind != media.Phone {
		return media.Transfer{}, errPhoneOnly
	}
	if err := s.checkDevice(ctx, c.User, map[media.DeviceID]media.DeviceKind{c.Device: media.Phone, to: media.Web}); err != nil {
		return media.Transfer{}, err
	}
	tr, err := s.open(ctx, media.Transfer{User: c.User, From: &c.Device, To: to, ToKind: media.Web, State: media.Running})
	if err != nil {
		return tr, err
	}
	if !tr.IsFrom(c.Device) {
		return tr, media.Refuse(media.Conflict, "Another phone is sending the chats to this device.")
	}
	s.notify(ctx, tr, &tr.To, connectionv1.TransferState_TRANSFER_STATE_STARTED, 0)
	return tr, nil
}

// Claim is what the new phone shows as a QR code.
type Claim struct {
	QR        logging.Secret // zero if the old phone has scanned it already
	ExpiresAt time.Time
}

// ToPhone starts a transfer to the calling, new phone. A repeat replaces the QR
// code until the old phone has scanned it.
func (s *Service) ToPhone(ctx context.Context, c media.Caller) (tr media.Transfer, claim Claim, err error) {
	if c.Kind != media.Phone {
		return tr, claim, errPhoneOnly
	}
	if err := s.checkDevice(ctx, c.User, map[media.DeviceID]media.DeviceKind{c.Device: media.Phone}); err != nil {
		return tr, claim, err
	}
	secret := make([]byte, secretBytes)
	_, _ = rand.Read(secret) // never fails
	text := base64.RawURLEncoding.EncodeToString(secret)
	expires := s.Now().Add(claimFor)
	tr, err = s.open(ctx, media.Transfer{User: c.User, To: c.Device, ToKind: media.Phone, State: media.Waiting,
		ClaimHash: hash(text), ClaimExpiresAt: &expires})
	if err != nil || tr.State != media.Waiting {
		return tr, claim, err
	}
	return tr, Claim{QR: logging.NewSecret(tr.ID.String() + "." + text), ExpiresAt: expires}, nil
}

func hash(secret string) []byte {
	sum := sha256.Sum256([]byte(secret))
	return sum[:]
}

// open stores a transfer or finds the open one of the same new device. One that
// still waits gets the new QR code.
func (s *Service) open(ctx context.Context, wanted media.Transfer) (tr media.Transfer, err error) {
	if wanted.ID, err = media.NewID[media.TransferID](); err != nil {
		return tr, err
	}
	wanted.LastActiveAt = s.Now()
	err = s.DB.InTx(ctx, "open_transfer", func(ctx context.Context, tx *postgres.Tx) error {
		if tr, err = tx.OpenTransfer(ctx, wanted); errors.Is(err, postgres.ErrNotFound) {
			return errors.New("the transfer was closed at this moment") // the app tries again
		} else if err != nil {
			return err
		}
		tr.LastActiveAt = wanted.LastActiveAt
		if tr.State == media.Waiting {
			tr.ClaimHash, tr.ClaimExpiresAt = wanted.ClaimHash, wanted.ClaimExpiresAt
		}
		return tx.SaveTransfer(ctx, tr)
	})
	return tr, err
}

// Claim lets the old phone take the QR code of the new one. A repeat by the same
// phone does nothing.
func (s *Service) Claim(ctx context.Context, c media.Caller, qr logging.Secret) (tr media.Transfer, err error) {
	if c.Kind != media.Phone {
		return tr, errPhoneOnly
	}
	idText, secret, _ := strings.Cut(qr.Reveal(), ".")
	id, err := media.ParseID[media.TransferID](idText)
	if err != nil {
		return tr, errBadCode
	}
	active, err := s.Devices.Active(ctx, c.User) // before the lock: no call while it is held
	if err != nil {
		return tr, err
	}
	isPhone := func(id media.DeviceID) bool {
		return slices.ContainsFunc(active, func(d media.Device) bool { return d.ID == id && d.Kind == media.Phone })
	}
	now := s.Now()
	err = s.DB.InTx(ctx, "claim_transfer", func(ctx context.Context, tx *postgres.Tx) error {
		tr, err = tx.LockTransfer(ctx, id)
		if errors.Is(err, postgres.ErrNotFound) {
			return errBadCode
		}
		if err != nil {
			return err
		}
		if tr.User != c.User || tr.To == c.Device || tr.ToKind != media.Phone ||
			subtle.ConstantTimeCompare(tr.ClaimHash, hash(secret)) != 1 {
			return errBadCode
		}
		if !isPhone(c.Device) || !isPhone(tr.To) {
			return errNoDevice
		}
		switch {
		case tr.State == media.Closed:
			return errBadCode
		case tr.State == media.Waiting && now.Before(*tr.ClaimExpiresAt):
			tr.From, tr.State = &c.Device, media.Running
		case !tr.IsFrom(c.Device):
			return errBadCode
		}
		tr.LastActiveAt = now
		return tx.SaveTransfer(ctx, tr)
	})
	if err != nil {
		return tr, err
	}
	s.notify(ctx, tr, &tr.To, connectionv1.TransferState_TRANSFER_STATE_STARTED, 0)
	return tr, nil
}

// role is the side of a transfer that a request is for.
type role int

const (
	oldPhone role = iota + 1
	newDevice
	eitherSide
)

// change runs fn on a locked transfer and notes that somebody uses it. Only the
// two devices of a transfer can see it. fn may change what SaveTransfer writes.
func (s *Service) change(ctx context.Context, operation string, c media.Caller, id media.TransferID, as role,
	fn func(context.Context, *postgres.Tx, *media.Transfer) error) (tr media.Transfer, err error) {
	now := s.Now()
	err = s.DB.InTx(ctx, operation, func(ctx context.Context, tx *postgres.Tx) error {
		tr, err = tx.LockTransfer(ctx, id)
		if errors.Is(err, postgres.ErrNotFound) {
			return errNone
		}
		if err != nil {
			return err
		}
		isOld, isNew := tr.IsFrom(c.Device), tr.To == c.Device
		if tr.User != c.User || !isOld && !isNew {
			return errNone
		}
		if as == oldPhone && !isOld || as == newDevice && !isNew {
			return media.Refuse(media.Forbidden, "The other device does this.")
		}
		if err := fn(ctx, tx, &tr); err != nil {
			return err
		}
		if tr.State == media.Closed {
			return nil
		}
		tr.LastActiveAt = now
		return tx.SaveTransfer(ctx, tr)
	})
	return tr, err
}

// Status is what both devices may ask at any time.
type Status struct {
	State media.TransferState
	Parts []media.TransferPart
	Total int // 0 until the old phone has sent all
}

// Status reads a transfer.
func (s *Service) Status(ctx context.Context, c media.Caller, id media.TransferID) (Status, error) {
	var parts []media.TransferPart
	tr, err := s.change(ctx, "read_transfer", c, id, eitherSide, func(ctx context.Context, tx *postgres.Tx, _ *media.Transfer) (err error) {
		parts, err = tx.Parts(ctx, id)
		return err
	})
	if err != nil {
		return Status{}, err
	}
	status := Status{State: tr.State, Parts: parts}
	if tr.State == media.Uploaded || tr.State == media.Closed && tr.Outcome != nil && *tr.Outcome == media.Finished {
		status.Total = len(parts)
	}
	return status, nil
}

// PartURL signs the address for a part. While 10 parts wait to be saved, the old
// phone must slow down.
func (s *Service) PartURL(ctx context.Context, c media.Caller, id media.TransferID, number int, size int64) (logging.Secret, error) {
	switch {
	case number < 1 || number > 1<<30:
		return logging.Secret{}, media.Refuse(media.Invalid, "part must be a positive number.")
	case size < 1:
		return logging.Secret{}, media.Refuse(media.Invalid, "size_bytes must be positive.")
	case size > maxPart:
		return logging.Secret{}, media.Refuse(media.TooLarge, "A part can have at most 100 MB.")
	}
	_, err := s.change(ctx, "start_part", c, id, oldPhone, func(ctx context.Context, tx *postgres.Tx, tr *media.Transfer) error {
		if tr.State != media.Running {
			return errNotOpen
		}
		old, err := tx.Part(ctx, id, number)
		switch {
		case errors.Is(err, postgres.ErrNotFound):
			waiting, err := tx.WaitingParts(ctx, id)
			if err != nil {
				return err
			}
			if waiting >= maxWaiting {
				return media.Refuse(media.SlowDown, "Wait until the other device has saved a part.")
			}
		case err != nil:
			return err
		case old.State != media.PartUploading:
			return media.Refuse(media.Conflict, "This part has arrived already.")
		}
		return tx.SavePart(ctx, id, media.TransferPart{Number: number, Size: size, State: media.PartUploading})
	})
	if err != nil {
		return logging.Secret{}, err
	}
	return s.Objects.PutURL(ctx, objectKey(id, number), size, s.URLTTL)
}

// PartArrived checks an uploaded part and offers it to the new device.
func (s *Service) PartArrived(ctx context.Context, c media.Caller, id media.TransferID, number int) error {
	size, err := s.Objects.Size(ctx, objectKey(id, number)) // before the lock
	if err != nil && !errors.Is(err, storage.ErrNoObject) {
		return err
	}
	tr, err := s.change(ctx, "part_arrived", c, id, oldPhone, func(ctx context.Context, tx *postgres.Tx, tr *media.Transfer) error {
		part, err := tx.Part(ctx, id, number)
		if errors.Is(err, postgres.ErrNotFound) {
			return media.Refuse(media.NotFound, "There is no such part.")
		}
		if err != nil || part.State != media.PartUploading {
			return err // or a repeat
		}
		if tr.State != media.Running {
			return errNotOpen
		}
		if size != part.Size {
			return media.Missing([]int{number})
		}
		part.State = media.PartReady
		return tx.SavePart(ctx, id, part)
	})
	if err != nil {
		return err
	}
	s.notify(ctx, tr, &tr.To, connectionv1.TransferState_TRANSFER_STATE_PART_READY, number)
	return nil
}

// AllUploaded says that the old phone has sent parts 1 to total.
func (s *Service) AllUploaded(ctx context.Context, c media.Caller, id media.TransferID, total int) error {
	if total < 0 {
		return media.Refuse(media.Invalid, "parts must not be negative.")
	}
	tr, err := s.change(ctx, "all_uploaded", c, id, oldPhone, func(ctx context.Context, tx *postgres.Tx, tr *media.Transfer) error {
		if tr.State != media.Running && tr.State != media.Uploaded {
			return errNotOpen
		}
		parts, err := tx.Parts(ctx, id)
		if err != nil {
			return err
		}
		if len(parts) > 0 && parts[len(parts)-1].Number > total {
			return media.Refuse(media.Invalid, "There are more parts than that.")
		}
		if missing := missingParts(parts, total); len(missing) > 0 {
			return media.Missing(missing)
		}
		tr.State = media.Uploaded
		return nil
	})
	if err != nil {
		return err
	}
	s.notify(ctx, tr, &tr.To, connectionv1.TransferState_TRANSFER_STATE_UPLOADED, 0)
	return nil
}

// missingParts lists the first numbers from 1 to total that have not arrived.
// parts are in order.
func missingParts(parts []media.TransferPart, total int) (missing []int) {
	next := 0
	for n := 1; n <= total && len(missing) < maxListed; n++ {
		if next < len(parts) && parts[next].Number == n {
			if parts[next].State == media.PartUploading {
				missing = append(missing, n)
			}
			next++
			continue
		}
		missing = append(missing, n)
	}
	return missing
}

// Download signs the address of a part for the new device.
func (s *Service) Download(ctx context.Context, c media.Caller, id media.TransferID, number int) (logging.Secret, error) {
	_, err := s.change(ctx, "download_part", c, id, newDevice, func(ctx context.Context, tx *postgres.Tx, tr *media.Transfer) error {
		return checkReady(ctx, tx, tr, number)
	})
	if err != nil {
		return logging.Secret{}, err
	}
	return s.Objects.GetURL(ctx, objectKey(id, number), s.URLTTL)
}

// checkReady refuses a part that cannot be read now.
func checkReady(ctx context.Context, tx *postgres.Tx, tr *media.Transfer, number int) error {
	part, err := tx.Part(ctx, tr.ID, number)
	switch {
	case errors.Is(err, postgres.ErrNotFound), err == nil && part.State == media.PartUploading:
		return media.Refuse(media.NotFound, "This part has not arrived.")
	case err != nil:
		return err
	case part.State == media.PartSaved || tr.State == media.Closed:
		return media.Refuse(media.Gone, "This part is no longer on the server.")
	}
	return nil
}

// PartSaved deletes a part that the new device has saved.
func (s *Service) PartSaved(ctx context.Context, c media.Caller, id media.TransferID, number int) error {
	repeated := false
	check := func(ctx context.Context, tx *postgres.Tx, tr *media.Transfer) error {
		repeated = false
		err := checkReady(ctx, tx, tr, number)
		if errors.Is(err, media.Refuse(media.Gone, "")) {
			repeated = true // saved, or the transfer was closed
			return nil
		}
		return err
	}
	if _, err := s.change(ctx, "check_part", c, id, newDevice, check); err != nil || repeated {
		return err
	}
	// The object goes first. If this server stops here, the app says "saved"
	// again; the other way round, the object would stay.
	if err := s.Objects.Delete(ctx, objectKey(id, number)); err != nil {
		return err
	}
	tr, err := s.change(ctx, "part_saved", c, id, newDevice, func(ctx context.Context, tx *postgres.Tx, tr *media.Transfer) error {
		if err := check(ctx, tx, tr); err != nil || repeated {
			return err
		}
		part, err := tx.Part(ctx, id, number)
		if err != nil {
			return err
		}
		part.State = media.PartSaved
		return tx.SavePart(ctx, id, part)
	})
	if err != nil || repeated {
		return err
	}
	s.notify(ctx, tr, tr.From, connectionv1.TransferState_TRANSFER_STATE_PART_SAVED, number)
	return nil
}

// Finish closes a transfer for the new device. Without skip, everything must
// have been saved.
func (s *Service) Finish(ctx context.Context, c media.Caller, id media.TransferID, skip bool) error {
	repeated := false
	outcome := media.Finished
	tr, err := s.change(ctx, "finish_transfer", c, id, newDevice, func(ctx context.Context, tx *postgres.Tx, tr *media.Transfer) error {
		if repeated = tr.State == media.Closed; repeated {
			return nil
		}
		waiting, err := tx.WaitingParts(ctx, id)
		if err != nil {
			return err
		}
		outcome = media.Finished
		if tr.State != media.Uploaded || waiting > 0 {
			if !skip {
				return media.Refuse(media.NotFinished, "Some parts have not been saved.")
			}
			outcome = media.Skipped
		}
		if err := tx.CloseTransfer(ctx, *tr, outcome, s.Now()); err != nil {
			return err
		}
		tr.State = media.Closed
		return nil
	})
	if err != nil || repeated {
		return err
	}
	s.closed(ctx, tr, outcome, tr.From)
	return nil
}
