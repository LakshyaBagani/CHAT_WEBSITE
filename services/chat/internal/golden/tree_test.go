package golden

import (
	"context"
	"errors"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/actor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/events"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
)

// actorDeps and fanoutDeps complete what the packages need, without any switch.
func actorDeps(w *world, d actor.Deps) actor.Deps { d.Plain = never{w}; return d }

func fanoutDeps(d events.FanoutDeps) events.FanoutDeps { return d }

func (s store) Claim(_ context.Context, u userlog.UserID, epoch int64, o actor.ClaimOptions) (c userlog.Claimed, err error) {
	err = s.m.w.query(s.name(u), "claim", writeTakes, func(ctx context.Context) (err error) {
		c, err = s.m.w.db.Claim(ctx, u, epoch, o)
		return err
	})
	return c, unknown("claim", err)
}

// never stands for the tables without a condition. Nobody may use them while the
// switches are off.
type never struct{ w *world }

func (n never) called(what string) error {
	n.w.t.Errorf("%s was called", what)
	return errors.New("the switches are off")
}

func (n never) LoadPlain(context.Context, userlog.UserID) (userlog.PlainRows, error) {
	return userlog.PlainRows{}, n.called("LoadPlain")
}

func (n never) Entries(context.Context, userlog.UserID, int64, int64, int) ([]*chatv1.LogEntry, error) {
	return nil, n.called("Entries")
}

func (n never) IDs(context.Context, userlog.UserID, []string) (map[string]*chatv1.IdRow, error) {
	return nil, n.called("IDs")
}

func (n never) WritePlain(context.Context, userlog.UserID, userlog.PlainWrite) error {
	return n.called("WritePlain")
}
func (n never) DropPlain(context.Context, userlog.UserID) error { return n.called("DropPlain") }
