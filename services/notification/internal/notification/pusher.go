package notification

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"slices"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/notification/internal/metrics"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
)

const (
	sendsAtOnce = 64 // to one provider
	sendLimit   = 5 * time.Second
	maxTries    = 3
	firstWait   = 50 * time.Millisecond
	longestWait = time.Second

	lookLimit = 2 * time.Second // to look up the phones before a send
	lookAgain = 500 * time.Millisecond

	// How long a server that died keeps others from an event. A claim is renewed
	// before each try, so it only has to outlast one: lookLimit and sendLimit.
	longClaim = 60 * time.Second
	// A ring lasts 45 seconds. It must still be of use when the claim has ended.
	shortClaim = lookLimit + sendLimit + 5*time.Second
)

// ClaimID tells the claims of an event apart.
type ClaimID struct{ uuid.UUID }

// claimLife is how long c may be claimed. This is the only place that decides it.
func (c Command) claimLife(now time.Time) time.Duration {
	if !c.Expires.IsZero() && c.Expires.Sub(now) < longClaim {
		return shortClaim
	}
	return longClaim
}

// SeenState is what is known about an event.
type SeenState int

const (
	Claimed SeenState = iota + 1 // by this call
	Taken                        // by someone who has not finished it
	Sent                         // finished
)

// Seen remembers which events are finished.
type Seen interface {
	// Claim takes an event for some time if it is free, or renews the claim.
	Claim(ctx context.Context, e EventID, by ClaimID, life time.Duration) (SeenState, error)
	MarkSent(ctx context.Context, e EventID) error
	// Release gives back a claim, unless someone else has the event by now.
	Release(ctx context.Context, e EventID, by ClaimID) error
}

// Phones knows where a user can be reached.
type Phones interface {
	// Recipients returns the phones of a user, and whether chat is muted at now.
	Recipients(ctx context.Context, u UserID, chat Chat, now time.Time) ([]Recipient, error)
	// DropToken forgets a token, unless the phone has another one by now.
	DropToken(ctx context.Context, d DeviceID, token logging.Token) error
}

// Directory finds names. It answers in time and without an error: a name that it
// cannot find is empty.
type Directory interface {
	Names(ctx context.Context, sender UserID, chat Chat) Names
}

// Deps are what a Pusher needs.
type Deps struct {
	Phones  Phones
	Seen    Seen
	Names   Directory
	Senders map[Platform]Sender
	Metrics *metrics.Metrics
	Log     *slog.Logger
	Now     func() time.Time
}

// errClaimLost: another server has the event now.
var errClaimLost = errors.New("the claim was lost")

// Pusher carries out commands. Each consumer has its own, so that messages never
// take the places of calls.
type Pusher struct {
	Deps
	slots map[Platform]chan struct{} // so one provider never takes the places of the other
}

// NewPusher makes a pusher.
func NewPusher(d Deps) *Pusher {
	p := &Pusher{Deps: d, slots: map[Platform]chan struct{}{}}
	for platform := range d.Senders {
		p.slots[platform] = make(chan struct{}, sendsAtOnce)
	}
	return p
}

// Handle carries out one command and returns when it is finished. ErrGivenUp
// means that it failed for good. After any other error it can be repeated.
//
// Commands for one user must come one after the other: then a phone never gets
// a retract before its message.
func (p *Pusher) Handle(ctx context.Context, c Command) error {
	if c.expired(p.Now()) {
		p.drop("expired")
		return nil
	}
	by := ClaimID{uuid.New()}
	var err error
	for {
		mine, claimErr := p.claim(ctx, c, by)
		if claimErr != nil || !mine {
			return claimErr
		}
		if err = p.push(ctx, c, by); !errors.Is(err, errClaimLost) {
			break
		}
	}
	// The result is saved even if the server is stopping.
	ctx = context.WithoutCancel(ctx)
	if err == nil {
		if err := p.Seen.MarkSent(ctx, c.Event); err != nil {
			p.Log.WarnContext(ctx, "a push may be repeated", "err", err)
		}
	} else if err := p.Seen.Release(ctx, c.Event, by); err != nil {
		p.Log.WarnContext(ctx, "a push is repeated later", "err", err)
	}
	return err
}

// claim waits until the event is free. mine is false if there is nothing left to
// do. Without Redis everyone gets the claim: a repeated push replaces the first
// one on the phone.
func (p *Pusher) claim(ctx context.Context, c Command, by ClaimID) (mine bool, err error) {
	for {
		state, err := p.Seen.Claim(ctx, c.Event, by, c.claimLife(p.Now()))
		if ctx.Err() != nil {
			return false, ctx.Err()
		}
		if err != nil {
			p.Log.WarnContext(ctx, "sending without the check for repeats", "err", err)
			return true, nil
		}
		switch state {
		case Claimed:
			return true, nil
		case Sent:
			p.drop("repeated")
			return false, nil
		}
		// Another server has it, or has died with it. Then its claim ends.
		if err := sleep(ctx, lookAgain); err != nil {
			return false, err
		}
		if c.expired(p.Now()) {
			p.drop("expired")
			return false, nil
		}
	}
}

func (p *Pusher) push(ctx context.Context, c Command, by ClaimID) error {
	list, err := p.Phones.Recipients(ctx, c.User, c.Chat, p.Now())
	if err != nil {
		return err
	}
	if len(list) == 0 {
		p.drop("no_phone")
		return nil
	}
	if c.mutable() && list[0].Muted {
		p.drop("muted")
		return nil
	}
	var names Names
	if c.Kind == Message || c.Kind == MissedCall {
		names = p.Names.Names(ctx, c.Sender, c.Chat)
	}
	// There is a second phone only while a new one takes over. The two do not
	// wait for each other.
	results := make([]error, len(list))
	var wg sync.WaitGroup
	for i, to := range list {
		wg.Go(func() {
			results[i] = p.deliver(logging.With(ctx, slog.Any(logging.KeyDeviceID, to.Device)), c, by, to.Phone, names)
		})
	}
	wg.Wait()
	if ctx.Err() != nil && errors.Join(results...) != nil {
		return ctx.Err() // some phone did not get it
	}
	return errors.Join(results...)
}

// Rings and missed calls ignore mutes. Retract and dismiss only remove things.
func (c Command) mutable() bool { return c.Kind == Message }

// deliver repeats until the phone has the push, or must not get it any more, or
// it is given up.
func (p *Pusher) deliver(ctx context.Context, c Command, by ClaimID, to Phone, names Names) error {
	tries, wait := 0, firstWait
	for {
		err := p.try(ctx, c, by, to, names)
		var later *TryLater
		var after time.Duration
		switch {
		case err == nil:
			return nil
		case ctx.Err() != nil:
			return ctx.Err()
		case errors.As(err, &later):
			if tries++; tries == maxTries {
				return fmt.Errorf("%w after %d tries: %w", ErrGivenUp, tries, err)
			}
			after = later.After
		case errors.Is(err, ErrGivenUp), errors.Is(err, errClaimLost):
			return err
		case errors.Is(err, ErrPaused): // no try: the command waits until the provider is back or it expires
		default:
			p.Log.WarnContext(ctx, "a push waits", "err", err) // the database is down
		}
		pause := max(after, wait/2+rand.N(wait/2))
		if !c.Expires.IsZero() {
			pause = min(pause, max(0, c.Expires.Sub(p.Now()))) // then it is dropped
		}
		if err := sleep(ctx, pause); err != nil {
			return err
		}
		wait = min(2*wait, longestWait)
	}
}

// try sends once. It first looks again at what can have changed since the
// command arrived: the user may have logged out, or muted the chat.
func (p *Pusher) try(ctx context.Context, c Command, by ClaimID, to Phone, names Names) error {
	select {
	case p.slots[to.Platform] <- struct{}{}:
		defer func() { <-p.slots[to.Platform] }()
	case <-ctx.Done():
		return ctx.Err()
	}
	now := p.Now()
	if c.expired(now) {
		p.drop("expired")
		return nil
	}
	state, err := p.Seen.Claim(ctx, c.Event, by, c.claimLife(now))
	if err == nil && state != Claimed {
		return errClaimLost // this server was slow, and another one took over
	}
	look, cancel := context.WithTimeout(ctx, lookLimit)
	defer cancel()
	list, err := p.Phones.Recipients(look, c.User, c.Chat, now)
	if err != nil {
		return err
	}
	i := slices.IndexFunc(list, func(r Recipient) bool { return r.Device == to.Device && r.Platform == to.Platform })
	if i < 0 {
		p.drop("no_phone")
		return nil
	}
	if c.mutable() && list[i].Muted {
		p.drop("muted")
		return nil
	}
	push, ok := build(c, list[i].Phone, names)
	if !ok {
		p.drop("no_voip_token")
		return nil
	}
	return p.send(ctx, c, to, push)
}

func (p *Pusher) send(ctx context.Context, c Command, to Phone, push Push) error {
	// A push that has started is finished, also when the server stops.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), sendLimit)
	defer cancel()
	start := time.Now()
	err := p.Senders[to.Platform].Send(ctx, push)
	if errors.Is(err, ErrPaused) {
		return err
	}
	p.Metrics.Seconds.Observe(time.Since(start).Seconds())
	result := "ok"
	var later *TryLater
	switch {
	case err == nil:
		p.Metrics.Age.Observe(max(0, p.Now().Sub(c.At).Seconds()))
	case errors.Is(err, ErrBadToken):
		result = "bad_token"
		p.Metrics.BadTokens.Inc()
		if err := p.Phones.DropToken(ctx, to.Device, push.Token); err != nil {
			p.Log.WarnContext(ctx, "a dead push token stays until the next push", "err", err)
		}
		err = nil // nothing more can be done for this phone
	case errors.As(err, &later):
		result = "later"
	default:
		result = "refused"
		err = fmt.Errorf("%w: %w", ErrGivenUp, err)
	}
	p.Metrics.Sent.WithLabelValues(string(to.Platform), string(push.Kind), result).Inc()
	return err
}

func (p *Pusher) drop(reason string) { p.Metrics.Dropped.WithLabelValues(reason).Inc() }

func sleep(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
