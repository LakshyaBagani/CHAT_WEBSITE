package bkstore

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"hash"
	"slices"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/bkstore/bkpb"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
)

const (
	frameBytes = 512 << 10 // about, in one entry of a checkpoint
	maxFlying  = 32        // entries of a checkpoint

	slowestCopy = 1_000_000              // bytes a second with CopyFollow, so that a checkpoint ends also when nobody writes
	lookEvery   = 100 * time.Millisecond // at how much the log has grown
)

// snapshot is a state at one change. It shares rows and contents with the state.
type snapshot struct {
	last, clock, rows int64
	users             []userSnapshot
	contents          []contentSnapshot
	live              map[LedgerID]int64
	disk              *rowView // the rows, if they are on the disk; then users have none, and contents is empty
}

func (s *snapshot) close() {
	if s.disk != nil {
		s.disk.close()
	}
}

type userSnapshot struct {
	head *bkpb.User // all but the rows
	rows []rowSnapshot
}

type rowSnapshot struct {
	kind userlog.Kind
	key  string
	*row
}

type contentSnapshot struct {
	*content
	at place
}

// snapshot copies what the state has now. It must be quick: everybody waits. All
// changes are saved at this moment.
func (s *state) snapshot() (*snapshot, error) {
	snap := &snapshot{last: s.last, clock: s.clock, rows: s.rows, live: map[LedgerID]int64{},
		users: make([]userSnapshot, 0, len(s.users)), contents: make([]contentSnapshot, 0, len(s.contents))}
	for id, u := range s.users {
		one := userSnapshot{head: &bkpb.User{User: bytes.Clone(id[:]), Owned: u.owned, Static: toStatic(u.static), EntriesDeletedTo: u.entriesTo,
			TasksDeletedTo: u.tasksTo, MessagesDeletedTo: u.messagesTo, LogTasksDeletedTo: u.logTasksTo, Dropped: u.dropped}}
		for work, n := range u.finished {
			one.head.Finished = append(one.head.Finished, &bkpb.Plain_Number{Key: work, Value: n.value, ExpiresMs: n.expires})
		}
		for device, n := range u.confirmed {
			if !s.over(n.expires) {
				one.head.Confirmed = append(one.head.Confirmed, &bkpb.Plain_Number{Key: device, Value: n.value, ExpiresMs: n.expires})
			}
		}
		for _, g := range u.burnt {
			one.head.Burnt = append(one.head.Burnt, &bkpb.Plain_Gap{After: g.After, Before: g.Before})
		}
		for epoch := range u.hints {
			one.head.Hints = append(one.head.Hints, epoch)
		}
		n := 0
		for _, rows := range u.rows {
			n += len(rows)
		}
		one.rows = make([]rowSnapshot, 0, n)
		for kind, rows := range u.rows {
			for key, r := range rows {
				one.rows = append(one.rows, rowSnapshot{kind, key, r})
			}
		}
		snap.users = append(snap.users, one)
	}
	if s.disk != nil {
		var err error
		if snap.disk, err = s.disk.view(); err != nil {
			return nil, err
		}
		s.era++ // no later row may need a ledger only because of a content from before
		return snap, nil
	}
	for _, c := range s.contents {
		snap.contents = append(snap.contents, contentSnapshot{c, c.at})
	}
	for l, n := range s.live {
		snap.live[l] = n
	}
	return snap, nil
}

// moveContents copies the contents of ledgers that are nearly empty into a new
// one, so that the old ones can go. It returns the new places.
func (r *Range) moveContents(ctx context.Context, t *term, snap *snapshot) (LedgerID, map[*content]place, error) {
	var move []contentSnapshot
	for _, c := range snap.contents {
		size, finished := t.upkeep.size[c.at.ledger]
		if finished && float64(snap.live[c.at.ledger]) < r.o.MoveBelow*float64(size) {
			move = append(move, c)
		}
	}
	if len(move) == 0 {
		return 0, nil, nil
	}
	slices.SortFunc(move, func(a, b contentSnapshot) int {
		if a.at.ledger != b.at.ledger {
			return int(a.at.ledger - b.at.ledger)
		}
		return int(a.at.entry - b.at.entry)
	})
	out, err := r.newLedger(ctx, t, "contents")
	if err != nil {
		return 0, nil, err
	}
	defer out.stop()
	places := make(map[*content]place, len(move))
	rec, size := &bkpb.Record{Format: format}, 0
	flush := func() error {
		if len(rec.Contents) == 0 {
			return nil
		}
		err := out.add(rec)
		rec, size = &bkpb.Record{Format: format}, 0
		return err
	}
	for part := range slices.Chunk(move, 1000) {
		rows := make([]*found, len(part))
		for i, c := range part {
			rows[i] = &found{row: &row{content: c.content}}
		}
		if err := r.fetch(ctx, rows); err != nil {
			return 0, nil, err
		}
		for i, c := range part {
			places[c.content] = place{out.id, out.next, int32(len(rec.Contents))}
			rec.Contents = append(rec.Contents, &bkpb.Content{Key: c.key[:], Data: rows[i].data})
			if size += len(rows[i].data); size >= frameBytes {
				if err := flush(); err != nil {
					return 0, nil, err
				}
			}
		}
	}
	if err := flush(); err != nil {
		return 0, nil, err
	}
	if err := out.finish(); err != nil {
		return 0, nil, err
	}
	t.upkeep.size[out.id] = out.bytes
	r.o.Metrics.moved.Add(float64(out.bytes))
	return out.id, places, nil
}

// frames puts the parts of a checkpoint into entries of about the same size.
type frames struct {
	out    *newLedger
	format uint32
	frame  *bkpb.Checkpoint
	size   int
}

// add counts what has just come into the frame, and sends it when it is full.
func (f *frames) add(more int, always bool) error {
	if f.size += more; f.size < frameBytes && !always {
		return nil
	}
	err := f.out.add(f.frame)
	f.frame, f.size = &bkpb.Checkpoint{Format: f.format}, 0
	return err
}

// checkpointFromDisk writes a checkpoint of a state with its rows on the disk. It
// holds only one frame of them at a time. It returns the ledgers that the rows need,
// and removes rows from the index whose time is over.
func (r *Range) checkpointFromDisk(ctx context.Context, t *term, snap *snapshot) (l LedgerID, size int64, needed map[LedgerID]bool, err error) {
	out, err := r.newLedger(ctx, t, "checkpoint")
	if err != nil {
		return 0, 0, nil, err
	}
	defer out.stop()
	f := &frames{out: out, format: formatDisk, frame: &bkpb.Checkpoint{Format: formatDisk}}
	for _, u := range snap.users { // their marks do not hide the rows that come after them
		f.frame.Users = append(f.frame.Users, u.head)
		if err := f.add(proto.Size(u.head), false); err != nil {
			return 0, 0, nil, err
		}
	}
	needed, rows, over := map[LedgerID]bool{}, int64(0), []userRow(nil)
	var part *bkpb.User // of the frame that is being filled
	all := snap.disk.t.prefix[:]
	err = snap.disk.walk(all, after(all), false, func(id userlog.UserID, kind userlog.Kind, key string, row *row) (bool, error) {
		if row.expires != 0 && row.expires <= snap.clock {
			if over = append(over, userRow{id, kind, key}); len(over) >= overAtOnce {
				if err := r.removeOver(t, over); err != nil {
					return false, err
				}
				over = over[:0]
			}
			return true, nil
		}
		p := &bkpb.Row{Kind: string(kind), Key: key, Body: row.body, ExpiresMs: row.expires}
		if x := row.content; x != nil {
			p.Content = x.key[:]
			p.Place = &bkpb.Place{Ledger: int64(x.at.ledger), Entry: x.at.entry, Index: x.at.index, Size: int32(x.size)}
			needed[x.at.ledger] = true
		}
		if part == nil || userlog.UserID(part.User) != id {
			part = &bkpb.User{User: bytes.Clone(id[:])}
			f.frame.Users = append(f.frame.Users, part)
		}
		part.Rows = append(part.Rows, p)
		rows++
		before := f.frame
		err := f.add(proto.Size(p)+4, false)
		if f.frame != before {
			part = nil
		}
		return true, err
	})
	if err != nil {
		return 0, 0, nil, err
	}
	if err := r.removeOver(t, over); err != nil {
		return 0, 0, nil, err
	}
	snap.rows = rows
	f.frame.Totals = &bkpb.Checkpoint_Totals{LastChange: snap.last, AtMs: snap.clock, Users: int64(len(snap.users)), Rows: rows}
	if err := f.add(0, true); err != nil {
		return 0, 0, nil, err
	}
	if err := out.finish(); err != nil {
		return 0, 0, nil, err
	}
	return out.id, out.bytes, needed, nil
}

// userRow names a row of a user.
type userRow struct {
	user userlog.UserID
	kind userlog.Kind
	key  string
}

// overAtOnce is how many rows removeOver looks at while it holds the mutex.
const overAtOnce = 64

// removeOver takes rows out of the index whose time is over. A row with the same key
// can have come since the snapshot, so it looks again, under the mutex. The walk has
// just read these blocks, so they are in memory.
func (r *Range) removeOver(t *term, rows []userRow) error {
	if len(rows) == 0 {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if t.err != nil {
		return t.err
	}
	now, err := t.st.disk.view()
	if err != nil {
		return err
	}
	defer now.close()
	b := t.st.disk.batch()
	for _, one := range rows {
		row, err := now.get(one.user, one.kind, one.key)
		if err == nil && row != nil && t.st.over(row.expires) {
			err = b.remove(one.user, one.kind, one.key)
		}
		if err != nil {
			b.cancel()
			return err
		}
	}
	return b.commit()
}

func (r *Range) writeCheckpoint(ctx context.Context, t *term, snap *snapshot, places map[*content]place) (LedgerID, int64, error) {
	out, err := r.newLedger(ctx, t, "checkpoint")
	if err != nil {
		return 0, 0, err
	}
	defer out.stop()
	frame, size := &bkpb.Checkpoint{Format: format}, 0
	add := func(more int, always bool) error {
		if size += more; size < frameBytes && !always {
			return nil
		}
		err := out.add(frame)
		frame, size = &bkpb.Checkpoint{Format: format}, 0
		return err
	}
	for _, c := range snap.contents { // before the rows that need them
		at := c.at
		if to, ok := places[c.content]; ok {
			at = to
		}
		frame.Contents = append(frame.Contents, &bkpb.Content{Key: c.key[:], Ledger: int64(at.ledger), Entry: at.entry, Index: at.index, Size: int32(c.size)})
		if err := add(48, false); err != nil {
			return 0, 0, err
		}
	}
	for _, u := range snap.users {
		part := u.head // the marks come first: they do not hide what comes with them
		frame.Users = append(frame.Users, part)
		if err := add(proto.Size(part), false); err != nil {
			return 0, 0, err
		}
		if len(frame.Users) == 0 {
			part = &bkpb.User{User: u.head.User}
			frame.Users = append(frame.Users, part)
		}
		for i, row := range u.rows {
			p := &bkpb.Row{Kind: string(row.kind), Key: row.key, Body: row.body, ExpiresMs: row.expires}
			if row.content != nil {
				p.Content = row.content.key[:]
			}
			part.Rows = append(part.Rows, p)
			if err := add(len(row.body)+len(row.key)+40, false); err != nil {
				return 0, 0, err
			}
			if len(frame.Users) == 0 && i < len(u.rows)-1 {
				part = &bkpb.User{User: u.head.User}
				frame.Users = append(frame.Users, part)
			}
		}
	}
	frame.Totals = &bkpb.Checkpoint_Totals{LastChange: snap.last, AtMs: snap.clock, Users: int64(len(snap.users)), Rows: snap.rows, Contents: int64(len(snap.contents))}
	if err := add(0, true); err != nil {
		return 0, 0, err
	}
	if err := out.finish(); err != nil {
		return 0, 0, err
	}
	return out.id, out.bytes, nil
}

// readCheckpoint fills an empty state. It returns the size of the checkpoint. It calls
// progress after each entry.
func (r *Range) readCheckpoint(ctx context.Context, s *state, l LedgerID, progress progress) (bytes int64, err error) {
	last, bytes, err := r.ledgers.Recover(ctx, l)
	if err != nil {
		return 0, fmt.Errorf("bookkeeper: open the checkpoint %d: %w", l, err)
	}
	progress(bytes, 0)
	var totals *bkpb.Checkpoint_Totals
	contents := int64(0)
	err = r.ledgers.Read(ctx, l, last, func(entry int64, data []byte) error {
		frame := &bkpb.Checkpoint{}
		if err := proto.Unmarshal(data, frame); err != nil {
			return fmt.Errorf("%w: entry %d of checkpoint %d: %w", errCorrupt, entry, l, err)
		}
		if frame.Format != s.format() && (s.disk != nil || frame.Format != formatDisk) || totals != nil {
			return fmt.Errorf("%w: entry %d of checkpoint %d", errCorrupt, entry, l)
		}
		for _, c := range frame.Contents {
			if len(c.Key) != len(contentKey{}) {
				return fmt.Errorf("%w: a content key of %d bytes", errCorrupt, len(c.Key))
			}
			key := contentKey(c.Key)
			s.contents[key] = &content{key: key, size: int(c.Size), at: place{LedgerID(c.Ledger), c.Entry, c.Index}, saved: true}
			contents++
		}
		var b *rowBatch
		if s.disk != nil {
			b = s.disk.batch()
		}
		for _, u := range frame.Users {
			err := s.restore(u)
			if err == nil && b != nil {
				s.rows += int64(len(u.Rows))
				err = s.putRows(b, userlog.UserID(u.User), s.users[userlog.UserID(u.User)], u.Rows)
			}
			if err != nil {
				if b != nil {
					b.cancel()
				}
				return err
			}
		}
		if b != nil {
			if err := b.commit(); err != nil {
				return err
			}
		}
		totals = frame.Totals
		progress(0, int64(len(data)))
		return nil
	})
	if err != nil {
		return 0, err
	}
	if totals == nil || totals.Users != int64(len(s.users)) || totals.Rows != s.rows || totals.Contents != contents && s.disk == nil {
		return 0, fmt.Errorf("%w: checkpoint %d is not complete", errCorrupt, l)
	}
	for _, c := range s.contents {
		if c.refs == 0 {
			return 0, fmt.Errorf("%w: checkpoint %d has a content that nobody uses", errCorrupt, l)
		}
	}
	s.last, s.clock = totals.LastChange, totals.AtMs
	return bytes, nil
}

// restore adds a user, or more rows of one, from a checkpoint.
func (s *state) restore(p *bkpb.User) error {
	if len(p.User) != len(userlog.UserID{}) {
		return fmt.Errorf("%w: a user id of %d bytes", errCorrupt, len(p.User))
	}
	id := userlog.UserID(p.User)
	u := s.user(id)
	if p.Static != nil {
		u.owned, u.static = p.Owned, fromStatic(p.Static)
		u.entriesTo, u.tasksTo, u.messagesTo, u.logTasksTo, u.dropped = p.EntriesDeletedTo, p.TasksDeletedTo, p.MessagesDeletedTo, p.LogTasksDeletedTo, p.Dropped
		raise(u.finished, p.Finished)
		raise(u.confirmed, p.Confirmed)
		for _, g := range p.Burnt {
			u.burnt = append(u.burnt, userlog.Gap{After: g.After, Before: g.Before})
		}
		for _, epoch := range p.Hints {
			u.hints[epoch] = true
		}
		s.hint(id, u)
	}
	return s.puts(id, u, p.Rows, nil)
}

// ---- writing a whole ledger

// newLedger is a ledger that is written, finished and read again before anybody
// relies on it.
type newLedger struct {
	r     *Range
	ctx   context.Context //nolint:containedctx // of this one ledger; stop ends it
	stop  context.CancelFunc
	id    LedgerID
	next  int64 // number of the next entry
	saved int64 // number of the last one that is saved
	bytes int64
	sum   hash.Hash
	a     Appender
	t     *term
	began time.Time
	logAt int64     // bytes in the log when it began
	went  time.Time // when the last entry was ready and the next one could go
}

func (r *Range) newLedger(ctx context.Context, t *term, use string) (*newLedger, error) {
	id, err := r.ledgers.Create(ctx, r.labels(t.upkeep.manifest.Generation, use))
	if err != nil {
		return nil, err
	}
	ctx, stop := context.WithCancel(ctx)
	a, err := r.ledgers.Append(ctx, id)
	if err != nil {
		stop()
		return nil, err
	}
	r.mu.Lock()
	logAt := t.logBytes
	r.mu.Unlock()
	now := time.Now()
	return &newLedger{r: r, ctx: ctx, stop: stop, id: id, saved: -1, sum: sha256.New(), a: a, t: t, began: now, logAt: logAt, went: now}, nil
}

func (w *newLedger) add(m proto.Message) error {
	data, err := proto.Marshal(m)
	if err != nil {
		return fmt.Errorf("bookkeeper: encode: %w", err)
	}
	if err := w.a.Send([][]byte{data}); err != nil {
		return err
	}
	w.sum.Write(data)
	w.bytes += int64(len(data))
	w.next++
	if err := w.until(w.next - 1 - maxFlying); err != nil {
		return err
	}
	if w.r.o.CopyFollow > 0 {
		return w.follow(int64(len(data)))
	}
	return w.pace(w.began, w.bytes, w.r.o.CopyRate)
}

// follow waits, after an entry of size bytes, until the next one may go: when the log has
// grown so much since this ledger began that CopyFollow times of it are more than what is
// written here. So the work is spread over the time until the next checkpoint, and several
// shards at once are an even load for the disk. It is never faster than CopyRate, and not
// slower than slowestCopy.
func (w *newLedger) follow(size int64) error {
	soonest, slowest := w.went, int64(slowestCopy)
	if fastest := w.r.o.CopyRate; fastest > 0 {
		soonest, slowest = soonest.Add(timeFor(size, fastest)), min(slowest, fastest)
	}
	latest := w.went.Add(timeFor(size, slowest))
	for {
		w.r.mu.Lock()
		grown := w.t.logBytes - w.logAt // no other log begins before the checkpoint is ready, see maintain
		w.r.mu.Unlock()
		due := latest
		if w.r.o.CopyFollow*float64(grown) >= float64(w.bytes) {
			due = soonest
		}
		now := time.Now()
		if !now.Before(due) {
			w.went = now
			return nil
		}
		if err := w.pause(min(due.Sub(now), lookEvery)); err != nil {
			return err
		}
	}
}

// pace waits until so many bytes may have gone to or from the disk since began, at rate
// bytes a second.
func (w *newLedger) pace(began time.Time, size, rate int64) error {
	if rate <= 0 {
		return nil
	}
	due := began.Add(timeFor(size, rate))
	for {
		wait := time.Until(due)
		if wait <= 0 {
			return nil
		}
		if err := w.pause(wait); err != nil {
			return err
		}
	}
}

// pause waits so long, or for one tick. Nobody else looks after the log meanwhile, so it
// also notices when that one gets no answers any more.
func (w *newLedger) pause(wait time.Duration) error {
	select {
	case <-time.After(min(wait, w.r.o.Tick)):
	case <-w.ctx.Done():
		return w.ctx.Err()
	}
	w.r.mu.Lock()
	defer w.r.mu.Unlock()
	w.r.endIfStuck(w.t)
	return nil
}

// timeFor is how long size bytes take at rate bytes a second.
func timeFor(size, rate int64) time.Duration {
	return time.Duration(float64(size) / float64(rate) * float64(time.Second))
}

// until waits until an entry is saved.
func (w *newLedger) until(entry int64) (err error) {
	for w.saved < entry && err == nil {
		w.saved, err = w.a.Recv()
	}
	return err
}

func (w *newLedger) finish() error {
	if err := w.until(w.next - 1); err != nil {
		return err
	}
	if err := w.r.ledgers.Seal(w.ctx, w.id); err != nil {
		return err
	}
	again, began, size := sha256.New(), time.Now(), int64(0)
	err := w.r.ledgers.Read(w.ctx, w.id, w.next-1, func(_ int64, data []byte) error {
		again.Write(data)
		size += int64(len(data))
		return w.pace(began, size, w.r.o.CheckRate)
	})
	if err == nil && !bytes.Equal(again.Sum(nil), w.sum.Sum(nil)) {
		err = errors.New("bookkeeper: a new ledger does not have what was written")
	}
	return err
}
