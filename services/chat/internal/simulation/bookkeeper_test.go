package simulation

import (
	"context"
	"math"
	"os"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/actor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/bkstore"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/storetest"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/shardroute"
)

// database is what a master needs from a store.
type database interface {
	actor.LogStore
	actor.PlainStore
	PutHint(ctx context.Context, u userlog.UserID, epoch int64) error
	DeleteHints(ctx context.Context, u userlog.UserID, epoch int64) error
}

// tables shows a test what is saved.
type tables interface {
	Rows(u userlog.UserID, kind userlog.Kind) int
	Hints(u userlog.UserID) int
	Ticking(u userlog.UserID) []*chatv1.LogEntry
	InLog(u userlog.UserID) []*chatv1.LogEntry
	Unfinished(u userlog.UserID) int
	Plain(u userlog.UserID) userlog.PlainRows
	Knows(u userlog.UserID, id string) bool
}

var _ tables = (*storetest.Memory)(nil)

// bookkeeper is the store of a shard on one server: the real one, on ledgers in memory
// that all servers share. As in a Chat process, it stays when another server becomes
// master, and is there again when this one does. A replaced master keeps it until then.
type bookkeeper struct {
	*bkstore.Range
	w     *world
	epoch *atomic.Int64 // of the last master that had it
}

// rangeFor returns what the server has of a shard. Two masters never have the same one
// at a time: a server tries to become master again only when its last term has ended.
func (m *master) rangeFor(id shardroute.ShardID) bookkeeper {
	m.w.mu.Lock()
	b, ok := m.at.ranges[id]
	delete(m.at.ranges, id)
	m.w.mu.Unlock()
	if !ok {
		epoch := &atomic.Int64{}
		// Small ledgers and many checkpoints, so that these happen in the trouble too.
		b = bookkeeper{bkstore.New(m.w.ledgers, bkstore.Options{Index: m.w.newIndex(),
			Namespace: "simulation", Name: string(id), Owner: m.at.addr, Epoch: epoch.Load, Retention: 30 * 24 * time.Hour,
			RotateBytes: 20_000, CheckpointBytes: 60_000, CheckpointRatio: 1, CopyRate: 5_000_000, CopyFollow: 1.25, MoveBelow: .5,
		}), m.w, epoch}
	}
	b.epoch.Store(m.epoch)
	return b
}

// end ends the term of a master that has lost its shard. Its server lives on.
func (m *master) end(id shardroute.ShardID) {
	m.registry.Close()
	m.w.mu.Lock()
	defer m.w.mu.Unlock()
	if b, ok := m.db.(bookkeeper); ok && !m.dead && !m.at.dead {
		m.at.ranges[id] = b
	}
}

// newIndex is an empty index for one master, if BK_TEST_INDEX asks for one: a new
// master never has what an earlier one had on its disk.
func (w *world) newIndex() *bkstore.Index {
	if os.Getenv("BK_TEST_INDEX") == "" {
		return nil
	}
	x, err := bkstore.NewFakeIndex(w.t.TempDir(), bkstore.IndexSizes{Cache: 1 << 20, Table: 8 << 20})
	if err != nil {
		w.t.Fatal(err)
	}
	w.t.Cleanup(func() { _ = x.Close() })
	return x
}

// ledgerFails says that a call to BookKeeper goes wrong.
func (w *world) ledgerFails() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	fails := w.faults != nil && !w.faults.healed && w.rnd.IntN(20*w.faults.rare) == 0
	if fails {
		w.n["ledger call failed"]++
	}
	return fails
}

func (b bookkeeper) Claim(ctx context.Context, u userlog.UserID, epoch int64, o actor.ClaimOptions) (c userlog.Claimed, err error) {
	err = b.w.database("claim", func() error { var err error; c, err = b.Range.Claim(ctx, u, epoch, o); return err })
	return c, err
}

func (b bookkeeper) Load(ctx context.Context, u userlog.UserID) (l userlog.Loaded, err error) {
	err = b.w.database("load", func() error { var err error; l, err = b.Range.Load(ctx, u); return err })
	return l, err
}

func (b bookkeeper) LoadPlain(ctx context.Context, u userlog.UserID) (rows userlog.PlainRows, err error) {
	err = b.w.database("load_plain", func() error { var err error; rows, err = b.Range.LoadPlain(ctx, u); return err })
	return rows, err
}

func (b bookkeeper) Row(ctx context.Context, u userlog.UserID, k userlog.RowKey) (body proto.Message, err error) {
	err = b.w.database("row", func() error { var err error; body, err = b.Range.Row(ctx, u, k); return err })
	return body, err
}

func (b bookkeeper) Messages(ctx context.Context, u userlog.UserID, after, upTo int64, limit int) (list []*chatv1.LogEntry, err error) {
	err = b.w.database("messages", func() error { var err error; list, err = b.Range.Messages(ctx, u, after, upTo, limit); return err })
	return list, err
}

func (b bookkeeper) Entries(ctx context.Context, u userlog.UserID, after, upTo int64, limit int) (list []*chatv1.LogEntry, err error) {
	err = b.w.database("entries", func() error { var err error; list, err = b.Range.Entries(ctx, u, after, upTo, limit); return err })
	return list, err
}

func (b bookkeeper) IDs(ctx context.Context, u userlog.UserID, ids []string) (rows map[string]*chatv1.IdRow, err error) {
	err = b.w.database("ids", func() error { var err error; rows, err = b.Range.IDs(ctx, u, ids); return err })
	return rows, err
}

func (b bookkeeper) Write(ctx context.Context, u userlog.UserID, epoch int64, batch *userlog.Batch) error {
	return b.w.database("write", func() error {
		err := b.Range.Write(ctx, u, epoch, batch)
		if err == nil && b.w.setting.Journal {
			b.w.applied(u, batch)
		}
		return err
	})
}

func (b bookkeeper) WritePlain(ctx context.Context, u userlog.UserID, p userlog.PlainWrite) error {
	return b.w.database("write_plain", func() error { return b.Range.WritePlain(ctx, u, p) })
}

func (b bookkeeper) DropPlain(ctx context.Context, u userlog.UserID) error {
	return b.w.database("drop_plain", func() error { return b.Range.DropPlain(ctx, u) })
}

func (b bookkeeper) PutHint(ctx context.Context, u userlog.UserID, epoch int64) error {
	return b.w.database("put_hint", func() error { return b.Range.PutHint(ctx, u, epoch) })
}

func (b bookkeeper) DeleteHints(ctx context.Context, u userlog.UserID, epoch int64) error {
	return b.w.database("delete_hints", func() error { return b.Range.DeleteHints(ctx, u, epoch) })
}

// ranges looks through the present master of a user, without failures of its own.
type ranges struct{ w *world }

// sure asks until there is an answer: a range can be opening just now.
func sure[T any](r ranges, u userlog.UserID, ask func(context.Context, *bkstore.Range) (T, error)) T {
	var none T
	var err error
	for range 300 {
		r.w.mu.Lock()
		m := r.w.masters[r.w.shardOf(u)]
		r.w.mu.Unlock()
		var answer T
		if answer, err = ask(context.Background(), m.db.(bookkeeper).Range); err == nil {
			return answer
		}
		if r.w.ctx.Err() != nil {
			return none
		}
		time.Sleep(100 * time.Millisecond)
	}
	r.w.t.Errorf("cannot read what is saved: %v", err)
	return none
}

func (r ranges) state(u userlog.UserID) userlog.Loaded {
	return sure(r, u, func(ctx context.Context, b *bkstore.Range) (userlog.Loaded, error) { return b.Load(ctx, u) })
}

func (r ranges) Plain(u userlog.UserID) userlog.PlainRows {
	return sure(r, u, func(ctx context.Context, b *bkstore.Range) (userlog.PlainRows, error) { return b.LoadPlain(ctx, u) })
}

func (r ranges) Rows(u userlog.UserID, kind userlog.Kind) int {
	if kind != userlog.KindTask {
		panic("only tasks")
	}
	return len(r.state(u).Tasks)
}

func (r ranges) Hints(u userlog.UserID) int {
	return sure(r, u, func(ctx context.Context, b *bkstore.Range) (n int, err error) {
		err = b.Hinted(ctx, shardroute.SlotOf(uuid.UUID(u)), 0, func(other userlog.UserID) {
			if other == u {
				n++
			}
		})
		return n, err
	})
}

func (r ranges) InLog(u userlog.UserID) []*chatv1.LogEntry {
	return sure(r, u, func(ctx context.Context, b *bkstore.Range) ([]*chatv1.LogEntry, error) {
		return b.Messages(ctx, u, 0, math.MaxInt64, 1<<20)
	})
}

func (r ranges) Ticking(u userlog.UserID) (list []*chatv1.LogEntry) {
	for _, e := range r.InLog(u) {
		if e.GetReceipts() != nil {
			list = append(list, e)
		}
	}
	return append(list, sure(r, u, func(ctx context.Context, b *bkstore.Range) ([]*chatv1.LogEntry, error) {
		return b.Entries(ctx, u, 0, math.MaxInt64, 1<<20)
	})...)
}

func (r ranges) Knows(u userlog.UserID, id string) bool {
	return sure(r, u, func(ctx context.Context, b *bkstore.Range) (map[string]*chatv1.IdRow, error) {
		return b.IDs(ctx, u, []string{id})
	})[id] != nil
}

func (r ranges) Unfinished(u userlog.UserID) int {
	static := sure(r, u, func(ctx context.Context, b *bkstore.Range) (userlog.Claimed, error) {
		r.w.mu.Lock()
		epoch := r.w.masters[r.w.shardOf(u)].epoch
		r.w.mu.Unlock()
		return b.Claim(ctx, u, epoch, actor.ClaimOptions{})
	}).Static
	now := time.Now()
	s := userlog.NewState(u, userlog.Limits{}, static, r.state(u), now)
	s.AddPlain(r.Plain(u), now)
	return s.TaskCount()
}
