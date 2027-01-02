package bkstore

import (
	"container/heap"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"

	"github.com/google/uuid"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/bkstore/bkpb"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/shardroute"
)

// Kinds of rows that plain writes save, beside those of userlog.
const (
	kindEntry     userlog.Kind = "entry"      // userlog.PlainWrite.Entries
	kindPlainTask userlog.Kind = "plain_task" // userlog.PlainWrite.Tasks
	kindPlainID   userlog.Kind = "plain_id"   // userlog.PlainWrite.IDs
)

const maxSeq = math.MaxInt64

var errCorrupt = errors.New("bookkeeper: the log of a range is damaged")

// row is one saved row. It is never changed.
type row struct {
	body    []byte
	content *content // nil: body has everything
	expires int64    // in ms; 0: never
}

func (r *row) size() int {
	if r.content != nil {
		return len(r.body) + r.content.size
	}
	return len(r.body)
}

type number struct{ value, expires int64 }

// user is what a range knows about one user.
type user struct {
	owned     bool
	static    userlog.Static
	rows      map[userlog.Kind]map[string]*row
	finished  map[string]number
	confirmed map[string]number
	hints     map[int64]bool // by epoch
	last      *change        // the last one, which may still be on its way

	// Only if the rows are on the disk.
	version int64                            // number of the last change in this term; 0: none
	open    map[userlog.Kind]map[string]bool // tasks that are not finished: a delete names only the last one
	gone    map[userlog.Kind]int64           // rows up to this seq are deleted; 0: not known

	// Deletes of plain writes also cover rows that come later.
	burnt      []userlog.Gap
	entriesTo  int64
	tasksTo    string
	messagesTo int64
	logTasksTo string
	dropped    bool // everything of plain writes, for ever
}

// state is a range in memory. The mutex of the range guards it. It changes only
// by apply, with changes that are in the ledgers or on their way there, and by
// tick.
type state struct {
	users    map[userlog.UserID]*user
	contents map[contentKey]*content
	hinted   map[shardroute.Slot]map[userlog.UserID]bool
	last     int64 // number of the last change
	clock    int64 // ms; never goes back, also not from one owner to the next
	rows     int64
	expiring expiries
	cache    *cache
	live     map[LedgerID]int64 // bytes of contents in each ledger that somebody needs

	// disk has the rows, or is nil: then they are in users. With it, contents has only
	// those that the cache holds or that are on their way, and live stays empty.
	disk *table
	era  int64 // grows with each checkpoint: a row uses the content of another one only within an era
}

// newState makes an empty state. index is nil if the rows stay in memory.
func newState(cacheBytes int64, index *Index) *state {
	s := &state{users: map[userlog.UserID]*user{}, contents: map[contentKey]*content{}, hinted: map[shardroute.Slot]map[userlog.UserID]bool{},
		cache: newCache(cacheBytes), live: map[LedgerID]int64{}, era: 1}
	if index != nil {
		s.disk = index.table()
		s.cache.each = contentOverhead
		s.cache.gone = func(c *content) {
			if s.contents[c.key] == c {
				delete(s.contents, c.key)
			}
		}
	}
	return s
}

// format is the number of the format that this state writes.
func (s *state) format() uint32 {
	if s.disk != nil {
		return formatDisk
	}
	return format
}

func (s *state) user(id userlog.UserID) *user {
	u := s.users[id]
	if u == nil {
		u = &user{rows: map[userlog.Kind]map[string]*row{}, finished: map[string]number{}, confirmed: map[string]number{}, hints: map[int64]bool{}}
		s.users[id] = u
	}
	return u
}

// get returns a row whose time is not over.
func (s *state) get(u *user, kind userlog.Kind, key string) *row {
	if r := u.rows[kind][key]; r != nil && !s.over(r.expires) {
		return r
	}
	return nil
}

func (s *state) over(expires int64) bool { return expires != 0 && expires <= s.clock }

// ---- changes of rows

// covered reports whether a delete has already named the row.
func (u *user) covered(kind userlog.Kind, key string) bool {
	switch kind {
	case userlog.KindMessage:
		return u.messagesTo > 0 && key <= userlog.SeqKey(u.messagesTo)
	case userlog.KindTask:
		return u.logTasksTo != "" && key <= u.logTasksTo
	case kindEntry:
		seq := seqOf(key)
		return u.dropped || seq <= u.entriesTo || slices.ContainsFunc(u.burnt, func(g userlog.Gap) bool { return seq > g.After && seq < g.Before })
	case kindPlainTask:
		return u.dropped || u.tasksTo != "" && key <= u.tasksTo
	case kindPlainID:
		return u.dropped
	}
	return false
}

func seqOf(key string) int64 {
	seq, err := strconv.ParseInt(key, 16, 64)
	if err != nil {
		return 0
	}
	return seq
}

func (s *state) put(id userlog.UserID, u *user, kind userlog.Kind, key string, r *row) {
	if r.content != nil {
		s.hold(r.content) // first: the row before it may have the same one
	}
	s.remove(u, kind, key)
	if u.covered(kind, key) || s.over(r.expires) {
		s.release(r.content)
		return
	}
	if u.rows[kind] == nil {
		u.rows[kind] = map[string]*row{}
	}
	u.rows[kind][key] = r
	s.rows++
	if r.expires != 0 {
		heap.Push(&s.expiring, expiry{r.expires, id, kind, key, r})
		if int64(len(s.expiring)) > 2*s.rows+1000 {
			s.forgetRemoved()
		}
	}
}

func (s *state) remove(u *user, kind userlog.Kind, key string) {
	if r := u.rows[kind][key]; r != nil {
		delete(u.rows[kind], key)
		s.rows--
		s.release(r.content)
	}
}

func (s *state) removeUpTo(u *user, kind userlog.Kind, last string) {
	for key := range u.rows[kind] {
		if key <= last {
			s.remove(u, kind, key)
		}
	}
}

func (s *state) hold(c *content) {
	if c.refs++; c.refs == 1 {
		s.contents[c.key] = c
		if c.saved {
			s.live[c.at.ledger] += int64(c.size)
		}
	}
}

func (s *state) release(c *content) {
	if c == nil {
		return
	}
	if c.refs--; c.refs > 0 {
		return
	}
	if s.contents[c.key] == c {
		delete(s.contents, c.key)
	}
	s.cache.drop(c)
	if c.saved {
		s.unlive(c)
	}
}

func (s *state) unlive(c *content) {
	if s.live[c.at.ledger] -= int64(c.size); s.live[c.at.ledger] <= 0 {
		delete(s.live, c.at.ledger)
	}
}

// place notes where a content is saved.
func (s *state) place(c *content, at place) {
	if c.saved && c.refs > 0 {
		s.unlive(c)
	}
	c.at, c.saved = at, true
	if c.refs > 0 {
		s.live[at.ledger] += int64(c.size)
	}
}

// ---- time

type expiry struct {
	at   int64
	user userlog.UserID
	kind userlog.Kind
	key  string
	row  *row
}

type expiries []expiry

func (e expiries) Len() int           { return len(e) }
func (e expiries) Less(i, j int) bool { return e[i].at < e[j].at }
func (e expiries) Swap(i, j int)      { e[i], e[j] = e[j], e[i] }
func (e *expiries) Push(x any)        { *e = append(*e, x.(expiry)) }
func (e *expiries) Pop() any {
	old := *e
	last := old[len(old)-1]
	old[len(old)-1] = expiry{}
	*e = old[:len(old)-1]
	return last
}

// tick moves the clock, and removes the rows whose time is over. This is not
// written down: whoever reads the ledgers later finds the same times in them.
func (s *state) tick(now int64) {
	s.clock = max(s.clock, now)
	for len(s.expiring) > 0 && s.expiring[0].at <= s.clock {
		e := heap.Pop(&s.expiring).(expiry)
		if u := s.users[e.user]; u != nil && u.rows[e.kind][e.key] == e.row {
			s.remove(u, e.kind, e.key)
		}
	}
}

// forgetRemoved drops the times of rows that are gone already. Without it these rows
// would stay in memory for as long as nobody had fetched them.
func (s *state) forgetRemoved() {
	s.expiring = slices.DeleteFunc(s.expiring, func(e expiry) bool {
		u := s.users[e.user]
		return u == nil || u.rows[e.kind][e.key] != e.row
	})
	heap.Init(&s.expiring)
}

// ---- apply

// apply carries out a change that was accepted. fresh has the contents that come
// with it. It fails only if the log is damaged.
func (s *state) apply(c *bkpb.Change, fresh map[contentKey]*content) error {
	if len(c.User) != len(userlog.UserID{}) {
		return fmt.Errorf("%w: a user id of %d bytes", errCorrupt, len(c.User))
	}
	id := userlog.UserID(c.User)
	u := s.user(id)
	s.last++
	u.version = s.last
	switch kind := c.Kind.(type) {
	case *bkpb.Change_Claim:
		u.owned, u.static.OwnerEpoch = true, kind.Claim.Epoch
		u.static.LogSeq += kind.Claim.Reserve
	case *bkpb.Change_Write:
		return s.write(id, u, kind.Write, fresh)
	case *bkpb.Change_Plain:
		return s.plain(id, u, kind.Plain, fresh)
	case *bkpb.Change_Drop:
		u.dropped = true
		for _, k := range []userlog.Kind{kindEntry, kindPlainTask, kindPlainID} {
			for key := range u.rows[k] {
				s.remove(u, k, key)
			}
		}
		clear(u.finished)
		clear(u.confirmed)
		u.burnt = nil
	case *bkpb.Change_Hint:
		u.hints[kind.Hint] = true
		s.hint(id, u)
	case *bkpb.Change_Unhint:
		for epoch := range u.hints {
			if epoch <= kind.Unhint {
				delete(u.hints, epoch)
			}
		}
		s.hint(id, u)
	default:
		return fmt.Errorf("%w: a change that this version does not know", errCorrupt)
	}
	return nil
}

func (s *state) hint(id userlog.UserID, u *user) {
	slot := shardroute.SlotOf(uuid.UUID(id))
	if len(u.hints) == 0 {
		delete(s.hinted[slot], id)
		return
	}
	if s.hinted[slot] == nil {
		s.hinted[slot] = map[userlog.UserID]bool{}
	}
	s.hinted[slot][id] = true
}

func (s *state) puts(id userlog.UserID, u *user, rows []*bkpb.Row, fresh map[contentKey]*content) error {
	if s.disk != nil {
		return nil // see index
	}
	for _, p := range rows {
		r := &row{body: p.Body, expires: p.ExpiresMs}
		if len(p.Content) > 0 {
			if len(p.Content) != len(contentKey{}) {
				return fmt.Errorf("%w: a content key of %d bytes", errCorrupt, len(p.Content))
			}
			key := contentKey(p.Content)
			if r.content = s.contents[key]; r.content == nil {
				r.content = fresh[key]
			}
			if r.content == nil && p.Place != nil {
				r.content = contentAt(key, p.Place)
			}
			if r.content == nil {
				return fmt.Errorf("%w: a content is missing", errCorrupt)
			}
		}
		s.put(id, u, userlog.Kind(p.Kind), p.Key, r)
	}
	return nil
}

func (s *state) write(id userlog.UserID, u *user, w *bkpb.Write, fresh map[contentKey]*content) error {
	u.static = fromStatic(w.Static)
	if u.static.Deleted {
		for _, kind := range userlog.Kinds {
			for key := range u.rows[kind] {
				s.remove(u, kind, key)
			}
		}
		return nil
	}
	if err := s.puts(id, u, w.Puts, fresh); err != nil {
		return err
	}
	for _, d := range w.Deletes {
		s.remove(u, userlog.Kind(d.Kind), d.Key)
	}
	if w.DeleteMessagesTo > 0 {
		s.removeUpTo(u, userlog.KindMessage, userlog.SeqKey(w.DeleteMessagesTo))
	}
	return nil
}

func (s *state) plain(id userlog.UserID, u *user, w *bkpb.Plain, fresh map[contentKey]*content) error {
	if !u.dropped {
		raise(u.finished, w.Finished)
		raise(u.confirmed, w.Confirmed)
	}
	if err := s.puts(id, u, w.Puts, fresh); err != nil {
		return err
	}
	for _, g := range w.Burnt {
		if g.Before <= u.entriesTo {
			continue
		}
		gap := userlog.Gap{After: g.After, Before: g.Before}
		if !u.dropped && !slices.Contains(u.burnt, gap) {
			u.burnt = append(u.burnt, gap)
		}
		for key := range u.rows[kindEntry] {
			if seq := seqOf(key); seq > gap.After && seq < gap.Before {
				s.remove(u, kindEntry, key)
			}
		}
	}
	if w.DeleteEntriesTo > u.entriesTo {
		u.entriesTo = w.DeleteEntriesTo
		s.removeUpTo(u, kindEntry, userlog.SeqKey(u.entriesTo))
		u.burnt = slices.DeleteFunc(u.burnt, func(g userlog.Gap) bool { return g.Before <= u.entriesTo+1 })
	}
	if w.DeleteTasksTo > u.tasksTo {
		u.tasksTo = w.DeleteTasksTo
		s.removeUpTo(u, kindPlainTask, u.tasksTo)
	}
	if w.DeleteMessagesTo > u.messagesTo {
		u.messagesTo = w.DeleteMessagesTo
		s.removeUpTo(u, userlog.KindMessage, userlog.SeqKey(u.messagesTo))
	}
	if w.DeleteLogTasksTo > u.logTasksTo {
		u.logTasksTo = w.DeleteLogTasksTo
		s.removeUpTo(u, userlog.KindTask, u.logTasksTo)
	}
	return nil
}

// contentAt is a content that is only in its ledger.
func contentAt(key contentKey, p *bkpb.Place) *content {
	return &content{key: key, size: int(p.Size), at: place{LedgerID(p.Ledger), p.Entry, p.Index}, saved: true}
}

// index does to the rows on the disk what a change says. apply has already done the
// rest. The places of the contents must be known.
func (s *state) index(b *rowBatch, c *bkpb.Change) error {
	id := userlog.UserID(c.User)
	u := s.user(id)
	switch kind := c.Kind.(type) {
	case *bkpb.Change_Write:
		w := kind.Write
		if w.Static.GetDeleted() {
			return s.removeKinds(b, id, u, userlog.Kinds)
		}
		if err := s.putRows(b, id, u, w.Puts); err != nil {
			return err
		}
		for _, d := range w.Deletes {
			delete(u.open[userlog.Kind(d.Kind)], d.Key)
			if err := b.remove(id, userlog.Kind(d.Kind), d.Key); err != nil {
				return err
			}
		}
		return s.removeSeqs(b, id, u, userlog.KindMessage, w.DeleteMessagesTo)
	case *bkpb.Change_Plain:
		w := kind.Plain
		if err := s.putRows(b, id, u, w.Puts); err != nil {
			return err
		}
		for _, g := range w.Burnt {
			if g.Before > g.After+1 {
				if err := b.removeSpan(id, kindEntry, userlog.SeqKey(g.After+1), userlog.SeqKey(g.Before-1)); err != nil {
					return err
				}
			}
		}
		return errors.Join(
			s.removeSeqs(b, id, u, kindEntry, w.DeleteEntriesTo),
			s.removeSeqs(b, id, u, userlog.KindMessage, w.DeleteMessagesTo),
			s.removeTasks(b, id, u, kindPlainTask, w.DeleteTasksTo),
			s.removeTasks(b, id, u, userlog.KindTask, w.DeleteLogTasksTo))
	case *bkpb.Change_Drop:
		return s.removeKinds(b, id, u, []userlog.Kind{kindEntry, kindPlainTask, kindPlainID})
	}
	return nil
}

func (s *state) putRows(b *rowBatch, id userlog.UserID, u *user, rows []*bkpb.Row) error {
	for _, p := range rows {
		kind := userlog.Kind(p.Kind)
		r := &row{body: p.Body, expires: p.ExpiresMs}
		if len(p.Content) > 0 {
			if len(p.Content) != len(contentKey{}) || p.Place == nil {
				return fmt.Errorf("%w: a content without a place", errCorrupt)
			}
			r.content = contentAt(contentKey(p.Content), p.Place)
		}
		if u.covered(kind, p.Key) || s.over(r.expires) {
			delete(u.open[kind], p.Key)
			if err := b.remove(id, kind, p.Key); err != nil { // an older one with this key
				return err
			}
			continue
		}
		switch kind {
		case userlog.KindTask, kindPlainTask:
			if u.open == nil {
				u.open = map[userlog.Kind]map[string]bool{}
			}
			if u.open[kind] == nil {
				u.open[kind] = map[string]bool{}
			}
			u.open[kind][p.Key] = true
		case userlog.KindMessage, kindEntry:
			if seq := seqOf(p.Key); seq <= u.gone[kind] {
				u.gone[kind] = seq - 1
			}
		}
		if err := b.put(id, kind, p.Key, r); err != nil {
			return err
		}
	}
	return nil
}

// removeSeqs deletes the rows up to a seq. Their numbers have few holes, so it names
// each one: a mark for a whole span makes every later read of the index slower.
func (s *state) removeSeqs(b *rowBatch, id userlog.UserID, u *user, kind userlog.Kind, to int64) error {
	gone := u.gone[kind]
	if to <= gone {
		return nil
	}
	if u.gone == nil {
		u.gone = map[userlog.Kind]int64{}
	}
	u.gone[kind] = to
	if gone == 0 || to-gone > farRows {
		return b.removeSpan(id, kind, userlog.SeqKey(0), userlog.SeqKey(to))
	}
	for seq := gone + 1; seq <= to; seq++ {
		if err := b.remove(id, kind, userlog.SeqKey(seq)); err != nil {
			return err
		}
	}
	return nil
}

func (s *state) removeTasks(b *rowBatch, id userlog.UserID, u *user, kind userlog.Kind, last string) error {
	if last == "" {
		return nil
	}
	for key := range u.open[kind] {
		if key <= last {
			delete(u.open[kind], key)
			if err := b.remove(id, kind, key); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *state) removeKinds(b *rowBatch, id userlog.UserID, u *user, kinds []userlog.Kind) error {
	for _, kind := range kinds {
		delete(u.open, kind)
		if err := b.removeKind(id, kind); err != nil {
			return err
		}
	}
	return nil
}

// raise takes numbers that only grow.
func raise(numbers map[string]number, by []*bkpb.Plain_Number) {
	for _, n := range by {
		if old, known := numbers[n.Key]; !known || n.Value > old.value || n.Value == old.value && n.ExpiresMs > old.expires {
			numbers[n.Key] = number{n.Value, n.ExpiresMs}
		}
	}
}

func toStatic(s userlog.Static) *bkpb.Static {
	return &bkpb.Static{OwnerEpoch: s.OwnerEpoch, Rev: s.Rev, LogSeq: s.LogSeq, LastSavedAtMs: s.LastSavedAtMs,
		DeliveredSeq: s.DeliveredSeq, Deleted: s.Deleted, DevicesCheckedAtMs: s.DevicesCheckedAtMs}
}

func fromStatic(s *bkpb.Static) userlog.Static {
	return userlog.Static{OwnerEpoch: s.GetOwnerEpoch(), Rev: s.GetRev(), LogSeq: s.GetLogSeq(), LastSavedAtMs: s.GetLastSavedAtMs(),
		DeliveredSeq: s.GetDeliveredSeq(), Deleted: s.GetDeleted(), DevicesCheckedAtMs: s.GetDevicesCheckedAtMs()}
}
