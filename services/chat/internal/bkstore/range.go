package bkstore

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/actor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/bkstore/bkpb"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
)

const (
	format     = 1 // the rows are in memory
	formatDisk = 2 // they are on the disk, and each one names the place of its content

	tellEvery = 10 * time.Second // that often an open says how far it is
)

// ErrClosed means that the range was closed.
var ErrClosed = errors.New("bookkeeper: the range is closed")

// errNotMaster means that this server does not lead the shard.
var errNotMaster = errors.New("bookkeeper: this server is not the master")

// Options are the settings of a Range. Zero values take the defaults.
type Options struct {
	Namespace string // the first part of all paths and labels
	Name      string // of the shard
	Owner     string // this instance, only to read
	Now       func() time.Time
	Log       *slog.Logger
	Metrics   *Metrics

	// Epoch returns the number of this server as the master of the shard, or 0 if
	// it is not. Without it, calls that name no number use the last one. Each of
	// these calls asks it, so it must be quick.
	Epoch func() int64

	// Index keeps the rows on the disk of this machine. nil: they stay in memory. A
	// range that was made with it can only be opened with it, and the other way round.
	Index *Index

	// Retention is the longest time that a message can stay, counted from when it
	// was accepted, whatever its row says. 0: only its row decides.
	Retention time.Duration

	SingleChanges bool // one change in each entry of a ledger, without grouping
	InFlight      int  // entries without an answer
	EntryChanges  int  // the most changes in an entry
	EntryBytes    int  // about
	QueueChanges  int  // more than that have to wait
	QueueBytes    int64
	CacheBytes    int64
	Reads         int // calls that read contents from BookKeeper at the same time

	AppendTimeout time.Duration // after that long without an answer, the range is opened again
	OpenTimeout   time.Duration // after that long without any progress, an open ends, and the next call tries it again

	Tick            time.Duration // how often maintenance looks
	RotateBytes     int64         // the size and age at which a ledger is ended
	RotateEvery     time.Duration
	CheckpointBytes int64 // written since the last checkpoint
	CheckpointEvery time.Duration
	CheckpointRatio float64 // a checkpoint also waits until this many times the size of the last one is written; 0: not
	CopyRate        int64   // bytes a second at which a checkpoint is written, so that messages find the disk free; 0: no limit
	CopyFollow      float64 // it is written so many times as fast as the log grows, at most at CopyRate; 0: always at CopyRate
	CheckRate       int64   // the same for reading it again, before anybody relies on it
	MoveBelow       float64 // contents leave a ledger if less than this part of it is needed
}

func (o Options) withDefaults() Options {
	or(&o.Now, time.Now, o.Now == nil)
	or(&o.Log, slog.New(slog.DiscardHandler), o.Log == nil)
	or(&o.InFlight, 32, o.InFlight == 0)
	or(&o.EntryChanges, 256, o.EntryChanges == 0)
	or(&o.EntryBytes, 64<<10, o.EntryBytes == 0) // whoever needs one content of an entry reads all of it
	or(&o.QueueChanges, 8192, o.QueueChanges == 0)
	or(&o.QueueBytes, 32<<20, o.QueueBytes == 0)
	or(&o.CacheBytes, 64<<20, o.CacheBytes == 0)
	or(&o.Reads, 8, o.Reads == 0)
	or(&o.AppendTimeout, 10*time.Second, o.AppendTimeout == 0)
	or(&o.OpenTimeout, time.Minute, o.OpenTimeout == 0)
	or(&o.Tick, time.Second, o.Tick == 0)
	or(&o.RotateBytes, 256<<20, o.RotateBytes == 0)
	or(&o.RotateEvery, time.Hour, o.RotateEvery == 0)
	or(&o.CheckpointBytes, 256<<20, o.CheckpointBytes == 0)
	or(&o.CheckpointEvery, 6*time.Hour, o.CheckpointEvery == 0)
	or(&o.MoveBelow, 0.25, o.MoveBelow == 0)
	or(&o.Metrics, NewMetrics(nil, ""), o.Metrics == nil)
	return o
}

func or[T any](p *T, v T, missing bool) {
	if missing {
		*p = v
	}
}

// Range has the logs of all users of one shard. It implements the stores of
// package actor. It opens itself when it is needed, and again after a failure.
type Range struct {
	o       Options
	ledgers Ledgers

	life context.Context // ends with Close
	end  context.CancelFunc
	work sync.WaitGroup // all goroutines

	reads chan struct{} // has one element for each call that reads contents

	mu      sync.Mutex
	want    int64 // the highest number of a master that a call has named
	term    *term
	opening *opening
	failed  time.Time // the last failure
}

// opening is a try to open the range that several calls wait for.
type opening struct {
	epoch int64 // the number that it is for
	done  chan struct{}
	term  *term
	err   error
}

// change is one change that was accepted and is on its way.
type change struct {
	proto    *bkpb.Change
	contents []*content // that it is the first to use; their data stays until it is saved
	raw      []*bkpb.Content
	used     map[contentKey]*content // all that its rows have; only with rows on the disk
	size     int
	clock    int64
	saved    chan struct{}
}

// record is an entry that was sent.
type record struct {
	entry   int64
	changes []*change
	bytes   int64
	sent    time.Time
}

// term is the time during which this program owns the range. The mutex of the
// range guards it. If anything goes wrong it ends, and with it the state.
type term struct {
	ctx    context.Context
	cancel context.CancelFunc
	st     *state
	err    error // why it has ended; set before ctx ends

	generation int64 // of the manifest since this term began; the next owner takes another one
	epoch      int64 // the highest number of a master that it is known to be good for

	log      logWriter
	next     int64 // number of the next entry
	logBytes int64
	logSince time.Time

	queue      []*change
	queueBytes int64
	flying     []*record
	paused     bool          // maintenance waits for all changes to be saved
	moved      chan struct{} // closed when something was saved, or the pause is over
	wake       chan struct{} // for the writer

	upkeep upkeep // belongs to the maintenance goroutine
}

// New makes a range. It is opened by the first call that needs it.
func New(ledgers Ledgers, o Options) *Range {
	life, end := context.WithCancel(context.Background())
	o = o.withDefaults()
	return &Range{o: o, ledgers: ledgers, life: life, end: end, reads: make(chan struct{}, o.Reads)}
}

// Close stops the range and waits for its goroutines. Changes that are not saved
// yet have an unknown result.
func (r *Range) Close() {
	r.mu.Lock()
	if r.term != nil {
		r.fail(r.term, ErrClosed) // before end: it says why the term is over
	}
	r.end()
	r.mu.Unlock()
	r.work.Wait()
}

func (r *Range) path() string { return "/" + r.o.Namespace + "/ranges/" + r.o.Name }

func (r *Range) format() uint32 {
	if r.o.Index != nil {
		return formatDisk
	}
	return format
}

func (r *Range) labels(generation int64, use string) map[string]string {
	return map[string]string{"namespace": r.o.Namespace, "range": r.o.Name, "generation": strconv.FormatInt(generation, 10), "use": use}
}

func (r *Range) now() int64 { return r.o.Now().UnixMilli() }

// ---- opening

// open returns the running term, or opens the range. epoch is the number of the
// master that the caller works for; 0: the present one, if this server knows it. While
// it knows of none it is losing the shard, and what it still has can be read.
func (r *Range) open(ctx context.Context, epoch int64) (*term, error) {
	asks := epoch == 0 && r.o.Epoch != nil
	if asks {
		epoch = r.o.Epoch()
	}
	r.mu.Lock()
	if asks && epoch == 0 && r.term == nil {
		r.mu.Unlock()
		return nil, errNotMaster
	}
	r.want = max(r.want, epoch)
	for {
		if t := r.term; t != nil && t.epoch >= epoch {
			r.mu.Unlock()
			return t, nil
		}
		if r.life.Err() != nil {
			r.mu.Unlock()
			return nil, ErrClosed
		}
		o := r.opening
		if o == nil {
			o = &opening{epoch: r.want, done: make(chan struct{})}
			r.opening = o
			wait := time.Until(r.failed.Add(100*time.Millisecond + rand.N(100*time.Millisecond)))
			r.work.Go(func() { r.runOpen(o, o.epoch, wait) })
		}
		r.mu.Unlock()
		select {
		case <-o.done:
			if o.epoch >= epoch {
				return o.term, o.err
			}
			// It had begun before this call, for a lower number.
		case <-ctx.Done():
			return nil, fmt.Errorf("bookkeeper: the range is being opened: %w", ctx.Err())
		}
		r.mu.Lock()
	}
}

func (r *Range) runOpen(o *opening, epoch int64, wait time.Duration) {
	ctx, cancel := context.WithCancelCause(r.life)
	defer cancel(nil)
	// A large state takes longer than the limit. If that counted from the beginning, such a
	// range would begin again and again, and never be open.
	limit := time.AfterFunc(r.o.OpenTimeout, func() {
		cancel(fmt.Errorf("bookkeeper: no progress for %s: %w", r.o.OpenTimeout, context.DeadlineExceeded))
	})
	defer limit.Stop()
	started, far := time.Now(), &headway{}
	progress := func(toRead, read int64) {
		limit.Reset(r.o.OpenTimeout)
		far.toRead.Add(toRead)
		far.read.Add(read)
	}
	r.work.Go(func() { r.tell(ctx, epoch, started, far) })
	select {
	case <-time.After(wait):
	case <-ctx.Done():
	}
	t, err := r.goOn(ctx, epoch)
	goesOn := t != nil
	if err == nil && !goesOn {
		t, err = r.takeOver(ctx, epoch, progress)
	}
	for range 5 {
		if !errors.Is(err, ErrFenced) {
			break
		}
		// The last owner has changed the manifest at the same moment, or a newer one
		// has come. The manifest says which.
		t, err = r.takeOver(ctx, epoch, progress)
	}
	if late := context.Cause(ctx); err != nil && errors.Is(late, context.DeadlineExceeded) {
		err = fmt.Errorf("%w: %s", late, err.Error()) // not wrapped: nobody has canceled it
	}
	if !goesOn {
		r.o.Metrics.opened(time.Since(started), err)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.opening = nil
	defer close(o.done)
	if goesOn {
		o.term = t
		return
	}
	if err == nil && r.life.Err() != nil {
		t.cancel()
		if t.st.disk != nil {
			_ = t.st.disk.drop() // what is left there disturbs nobody
		}
		err = ErrClosed
	}
	if err != nil {
		r.failed = time.Now()
		r.o.Log.WarnContext(ctx, "bookkeeper: a range did not open", "range", r.o.Name, "epoch", epoch, "error", err)
		o.err = err
	} else {
		r.term, o.term = t, t
		r.work.Go(func() { r.write(t) })
		r.work.Go(func() { r.receive(t) })
		r.work.Go(func() { r.maintain(t) })
		if disk := t.st.disk; disk != nil {
			r.work.Go(func() {
				<-t.ctx.Done()
				r.mu.Lock() // from here on nobody writes for this term
				r.fail(t, t.ctx.Err())
				r.mu.Unlock()
				if err := disk.drop(); err != nil {
					r.o.Log.Warn("bookkeeper: rows of an old term stay in the index", "range", r.o.Name, "error", err)
				}
			})
		}
		r.o.Log.InfoContext(ctx, "bookkeeper: a range is open", "range", r.o.Name, "epoch", epoch,
			"generation", t.upkeep.manifest.Generation, "changes", t.st.last, "rows", t.st.rows, "ledger", int64(t.log.id), "took", time.Since(started))
	}
}

// headway is how far an open has come, in bytes. toRead grows when a ledger is found.
type headway struct{ toRead, read atomic.Int64 }

// tell writes a line from time to time until ctx ends: a large state takes long, and then
// somebody wants to know whether it goes on.
func (r *Range) tell(ctx context.Context, epoch int64, started time.Time, far *headway) {
	every := time.NewTicker(tellEvery)
	defer every.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-every.C:
			took, read := time.Since(started), far.read.Load()
			r.o.Log.InfoContext(ctx, "bookkeeper: a range is being opened", "range", r.o.Name, "epoch", epoch,
				"read", read, "found", far.toRead.Load(), "mb_per_second", float64(read)/1e6/took.Seconds(), "took", took)
		}
	}
}

// goOn returns the open term if it is good for a higher number too: if the manifest still
// has its generation, nobody else has opened the range since, and the change was one of
// the ring. Otherwise it ends the term and returns nil. BookKeeper tells a writer that it
// was replaced only when it writes, so one that was idle cannot know it, and its state has
// nothing of what the others have saved.
//
// Somebody can still take over after the look at the manifest. As at any other time, the
// next write finds that out.
func (r *Range) goOn(ctx context.Context, epoch int64) (*term, error) {
	r.mu.Lock()
	t := r.term
	r.mu.Unlock()
	if t == nil {
		return nil, nil
	}
	m, _, err := r.manifest(ctx)
	if err != nil {
		return nil, err // the term stays as it is, and is not for this number
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if m.Generation != t.generation {
		r.fail(t, ErrFenced)
	}
	if t.err != nil {
		return nil, nil
	}
	t.epoch = max(t.epoch, epoch)
	return t, nil
}

// takeOver makes this program the owner. The order matters: first the manifest
// names the new owner, so that the last one cannot add a ledger any more. Then
// the ledgers are fenced, so that it cannot add an entry. Only then they are read.
// It calls progress after each entry.
func (r *Range) takeOver(ctx context.Context, epoch int64, progress progress) (*term, error) {
	m, version, err := r.manifest(ctx)
	if err != nil {
		return nil, err
	}
	if m.Epoch > epoch {
		return nil, actor.ErrNewerMaster
	}
	m.Generation++
	m.Epoch, m.Owner = epoch, r.o.Owner
	if version, err = r.putManifest(ctx, m, version); err != nil {
		return nil, err
	}

	t := &term{st: newState(r.o.CacheBytes, r.o.Index), generation: m.Generation, epoch: epoch, moved: make(chan struct{}), wake: make(chan struct{}, 1)}
	t.upkeep.start(m, version, time.Now())
	open := false
	if disk := t.st.disk; disk != nil {
		defer func() {
			if !open {
				_ = disk.drop() // what is left there disturbs nobody
			}
		}()
	}
	if err := r.replay(ctx, t, progress); err != nil {
		return nil, err
	}
	t.st.tick(max(r.now(), m.ClockMs))

	log, err := r.ledgers.Create(ctx, r.labels(m.Generation, "log"))
	if err != nil {
		return nil, err
	}
	m = proto.CloneOf(m)
	m.Logs = slices.DeleteFunc(m.Logs, func(l int64) bool { return t.upkeep.empty[LedgerID(l)] })
	for l := range t.upkeep.empty {
		m.Doomed = append(m.Doomed, int64(l))
	}
	m.Logs, m.ClockMs = append(m.Logs, int64(log)), t.st.clock
	if err := r.install(ctx, t, m); err != nil {
		return nil, err
	}
	t.ctx, t.cancel = context.WithCancel(r.life)
	w, err := r.logWriter(t, log)
	if err != nil {
		t.cancel()
		return nil, err
	}
	t.use(w)
	open = true
	return t, nil
}

// logWriter is the way to a ledger that the manifest names already.
type logWriter struct {
	id       LedgerID
	appender Appender
	end      context.CancelFunc
}

func (r *Range) logWriter(t *term, l LedgerID) (logWriter, error) {
	ctx, cancel := context.WithCancel(t.ctx)
	a, err := r.ledgers.Append(ctx, l)
	if err != nil {
		cancel()
		return logWriter{}, err
	}
	return logWriter{l, a, cancel}, nil
}

// use goes on in another ledger. The caller holds the mutex, and all changes are
// saved.
func (t *term) use(w logWriter) {
	t.log = w
	t.next, t.logBytes, t.logSince = 0, 0, time.Now()
}

func (r *Range) manifest(ctx context.Context) (*bkpb.Manifest, int32, error) {
	m, version, err := r.anyManifest(ctx)
	if err == nil && m.Format != r.format() {
		return nil, 0, fmt.Errorf("bookkeeper: the manifest of %s has format %d, not %d: it was made without the index, or with it", r.o.Name, m.Format, r.format())
	}
	return m, version, err
}

// anyManifest also reads the manifest of a range that keeps its rows elsewhere.
func (r *Range) anyManifest(ctx context.Context) (*bkpb.Manifest, int32, error) {
	data, version, err := r.ledgers.Node(ctx, r.path())
	if errors.Is(err, ErrNotThere) {
		return &bkpb.Manifest{Format: r.format()}, -1, nil
	}
	if err != nil {
		return nil, 0, err
	}
	m := &bkpb.Manifest{}
	if err := proto.Unmarshal(data, m); err != nil {
		return nil, 0, fmt.Errorf("bookkeeper: the manifest of %s is damaged: %w", r.o.Name, err)
	}
	if m.Format != format && m.Format != formatDisk {
		return nil, 0, fmt.Errorf("bookkeeper: the manifest of %s has format %d", r.o.Name, m.Format)
	}
	return m, version, nil
}

// putManifest changes the manifest if it still has this version. If the answer
// gets lost, it looks whether the change is there.
func (r *Range) putManifest(ctx context.Context, m *bkpb.Manifest, version int32) (int32, error) {
	data, err := stable.Marshal(m)
	if err != nil {
		return 0, fmt.Errorf("bookkeeper: encode a manifest: %w", err)
	}
	next, err := r.ledgers.PutNode(ctx, r.path(), data, version)
	if err == nil {
		return next, nil
	}
	saved, at, readErr := r.ledgers.Node(ctx, r.path())
	if readErr == nil && string(saved) == string(data) {
		return at, nil // our own: generation, owner and lists are the same
	}
	return 0, errors.Join(err, readErr)
}

// progress hears how many bytes an open has found to read, and how many it has read.
type progress func(toRead, read int64)

// replay applies the checkpoint and all ledgers after it.
func (r *Range) replay(ctx context.Context, t *term, progress progress) error {
	m, started := t.upkeep.manifest, time.Now()
	for _, k := range m.Kept {
		t.upkeep.size[LedgerID(k.Ledger)] = k.Bytes
	}
	if m.HasCheckpoint {
		bytes, err := r.readCheckpoint(ctx, t.st, LedgerID(m.Checkpoint), progress)
		if err != nil {
			return err
		}
		t.upkeep.checkpoint = bytes
	}
	checkpointed := time.Now()
	type end struct {
		last, bytes int64
		err         error
	}
	ends := make([]end, len(m.Logs))
	var all sync.WaitGroup
	for i, l := range m.Logs { // at the same time: each one waits for bookies that are gone
		all.Go(func() { ends[i].last, ends[i].bytes, ends[i].err = r.ledgers.Recover(ctx, LedgerID(l)) })
	}
	all.Wait()
	for _, e := range ends {
		progress(e.bytes, 0)
	}
	fenced, applied := time.Now(), time.Duration(0)
	for i, l := range m.Logs {
		if ends[i].err != nil {
			return fmt.Errorf("bookkeeper: fence ledger %d: %w", l, ends[i].err)
		}
		id := LedgerID(l)
		if ends[i].last < 0 {
			t.upkeep.empty[id] = true
			continue
		}
		t.upkeep.size[id] = ends[i].bytes
		t.upkeep.since += ends[i].bytes
		err := r.ledgers.Read(ctx, id, ends[i].last, func(entry int64, data []byte) error {
			began := time.Now()
			defer func() { applied += time.Since(began) }()
			rec := &bkpb.Record{}
			if err := proto.Unmarshal(data, rec); err != nil {
				return fmt.Errorf("%w: entry %d of ledger %d: %w", errCorrupt, entry, l, err)
			}
			if err := t.st.replay(rec, id, entry); err != nil {
				return fmt.Errorf("entry %d of ledger %d: %w", entry, l, err)
			}
			progress(0, int64(len(data)))
			return nil
		})
		if err != nil {
			return err
		}
	}
	r.o.Log.InfoContext(ctx, "bookkeeper: a range is read", "range", r.o.Name, "logs", len(m.Logs), "bytes", t.upkeep.since, "checkpoint_bytes", t.upkeep.checkpoint,
		"checkpoint_took", checkpointed.Sub(started), "fence_took", fenced.Sub(checkpointed), "logs_took", time.Since(fenced), "apply_took", applied)
	return nil
}

// replay applies a record that was read.
func (s *state) replay(rec *bkpb.Record, l LedgerID, entry int64) error {
	if rec.Format != s.format() && s.disk != nil || rec.Format > formatDisk {
		return fmt.Errorf("%w: a record of format %d", errCorrupt, rec.Format)
	}
	if rec.FirstChange != s.last+1 {
		return fmt.Errorf("%w: change %d follows change %d", errCorrupt, rec.FirstChange, s.last)
	}
	if s.disk != nil {
		return s.replayToDisk(rec)
	}
	fresh := make(map[contentKey]*content, len(rec.Contents))
	for i, c := range rec.Contents {
		if len(c.Key) != len(contentKey{}) {
			return fmt.Errorf("%w: a content key of %d bytes", errCorrupt, len(c.Key))
		}
		key, at := contentKey(c.Key), place{l, entry, int32(i)}
		if old := s.contents[key]; old != nil {
			// The writer had forgotten it already, or it does so before it uses this one.
			// So only this one is sure to stay.
			s.place(old, at)
			fresh[key] = old
			continue
		}
		fresh[key] = &content{key: key, size: len(c.Data), data: c.Data, at: at, saved: true}
	}
	for _, c := range rec.Changes {
		if err := s.apply(c, fresh); err != nil {
			return err
		}
	}
	for _, c := range fresh {
		if c.refs > 0 {
			s.cache.use(c, true)
		}
	}
	// Only now. The writer's clock was at most this when it accepted the changes,
	// so everything that they use must still be here before.
	s.tick(rec.AtMs)
	return nil
}

// replayToDisk applies a record to a state with its rows on the disk. The rows name
// their contents, so these are not needed here.
func (s *state) replayToDisk(rec *bkpb.Record) error {
	b := s.disk.batch()
	for _, c := range rec.Changes {
		if err := s.apply(c, nil); err != nil {
			return err
		}
		if err := s.index(b, c); err != nil {
			return err
		}
	}
	if err := b.commit(); err != nil {
		return err
	}
	s.tick(rec.AtMs)
	return nil
}

// fail ends a term. All changes that are not saved have an unknown result. The
// caller holds the mutex.
func (r *Range) fail(t *term, err error) {
	if t.err != nil {
		return
	}
	t.err = err
	t.cancel()
	if r.term == t {
		r.term, r.failed = nil, time.Now()
	}
	if !errors.Is(err, ErrClosed) {
		r.o.Metrics.failures.Inc()
		r.o.Log.Warn("bookkeeper: a range has stopped", "range", r.o.Name, "ledger", int64(t.log.id), "unsaved", len(t.queue)+len(t.flying), "error", err)
	}
	t.queue, t.flying = nil, nil
}

func (r *Range) failLocked(t *term, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.fail(t, err)
}

// ---- changes

func (t *term) signal() {
	select {
	case t.wake <- struct{}{}:
	default:
	}
}

// moves tells those who wait for room, or for the end of a pause.
func (t *term) moves() {
	close(t.moved)
	t.moved = make(chan struct{})
}

// change asks plan for a change to a user, and waits until it is saved. plan runs
// under the mutex and must be quick. If it returns no change, there is nothing to
// save; its error is returned. Even then change waits until everything is saved
// that plan has seen of the user: nobody may hear of what can still get lost.
func (r *Range) change(ctx context.Context, epoch int64, id userlog.UserID, operation string, plan func(*state, *user) (*planned, error)) (err error) {
	started := time.Now()
	defer func() { r.o.Metrics.call(operation, time.Since(started), err) }()
	t, err := r.open(ctx, epoch)
	if err != nil {
		return err
	}
	r.mu.Lock()
	for t.err == nil && (t.paused || len(t.queue) >= r.o.QueueChanges || t.queueBytes >= r.o.QueueBytes) {
		moved := t.moved
		r.mu.Unlock()
		select {
		case <-moved:
		case <-t.ctx.Done():
		case <-ctx.Done():
			return ctx.Err() // nothing was accepted
		}
		r.mu.Lock()
	}
	if t.err != nil {
		defer r.mu.Unlock()
		return t.err // nothing was accepted
	}
	t.st.tick(r.now())
	u := t.st.users[id]
	if u == nil {
		u = &user{} // only to read: asking about somebody adds nobody
	}
	p, planErr := plan(t.st, u)
	if p != nil && planErr == nil {
		c := p.accept(t.st, id)
		if err := t.st.apply(c.proto, p.fresh); err != nil {
			r.fail(t, err)
			r.mu.Unlock()
			return err
		}
		t.queue = append(t.queue, c)
		t.queueBytes += int64(c.size)
		u = t.st.users[id] // perhaps new
		u.last = c
		t.signal()
	}
	wait := u.last
	r.mu.Unlock()
	if err := t.wait(ctx, wait); err != nil {
		return err // what plan has seen may never have been saved, so its error says nothing
	}
	return planErr
}

// wait waits until a change is saved. nil: there is none.
func (t *term) wait(ctx context.Context, c *change) error {
	if c == nil {
		return nil
	}
	select {
	case <-c.saved:
		return nil
	default:
	}
	select {
	case <-c.saved:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("bookkeeper: %w: %w", actor.ErrUnknown, ctx.Err())
	case <-t.ctx.Done():
		select {
		case <-c.saved:
			return nil
		default:
		}
		return fmt.Errorf("bookkeeper: %w: %w", actor.ErrUnknown, t.err) // set before ctx ended
	}
}

// planned is a change that a call wants, with the contents that it has.
type planned struct {
	proto *bkpb.Change
	mine  map[contentKey][]byte
	fresh map[contentKey]*content
}

// accept fills in what depends on the state: which contents are new.
func (p *planned) accept(s *state, id userlog.UserID) *change {
	p.proto.User = id[:]
	c := &change{proto: p.proto, clock: s.clock, saved: make(chan struct{})}
	p.fresh = map[contentKey]*content{}
	if s.disk != nil && len(p.mine) > 0 {
		c.used = make(map[contentKey]*content, len(p.mine))
	}
	for key, data := range p.mine {
		old := s.contents[key]
		if old != nil && (s.disk == nil || old.era == s.era) {
			if s.disk != nil {
				c.used[key] = old
			}
			continue
		}
		x := &content{key: key, size: len(data), data: data, era: s.era}
		if s.disk != nil {
			if old != nil {
				s.cache.drop(old)
			}
			s.contents[key], c.used[key] = x, x
		}
		p.fresh[key] = x
		c.contents = append(c.contents, x)
		c.raw = append(c.raw, &bkpb.Content{Key: key[:], Data: data})
		c.size += len(data) + 32
	}
	c.size += proto.Size(p.proto) + 8
	return c
}

// ---- the writer and the receiver of a term

// write makes entries of the changes that wait, and sends them. It never waits
// for more changes: a single one leaves at once, and more of them share an entry
// only if they came while enough entries were on their way.
func (r *Range) write(t *term) {
	for {
		select {
		case <-t.wake:
		case <-t.ctx.Done():
			return
		}
		for {
			records, batch, appender := r.take(t)
			if len(records) == 0 {
				break
			}
			entries := make([][]byte, len(records))
			size := int64(0)
			for i, rec := range records {
				data, err := proto.Marshal(rec)
				if err != nil {
					r.failLocked(t, fmt.Errorf("bookkeeper: encode a record: %w", err))
					return
				}
				entries[i] = data
				size += int64(len(data))
				r.o.Metrics.entry(len(rec.Changes), len(data))
			}
			r.mu.Lock()
			for i, b := range batch {
				b.bytes = int64(len(entries[i]))
			}
			t.logBytes += size
			r.mu.Unlock()
			if err := appender.Send(entries); err != nil {
				r.failLocked(t, err)
				return
			}
		}
	}
}

// take forms the next records, as many as may be on their way.
func (r *Range) take(t *term) (records []*bkpb.Record, batch []*record, a Appender) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if t.err != nil {
		return nil, nil, nil
	}
	most := r.o.EntryChanges
	if r.o.SingleChanges {
		most = 1
	}
	first := t.st.last - int64(len(t.queue)) + 1
	var rows *rowBatch
	if t.st.disk != nil && len(t.queue) > 0 && len(t.flying) < r.o.InFlight {
		rows = t.st.disk.batch()
	}
	for len(t.queue) > 0 && len(t.flying) < r.o.InFlight {
		rec := &bkpb.Record{Format: t.st.format(), FirstChange: first}
		b := &record{entry: t.next, sent: time.Now()}
		size, n := 0, 0
		for n < len(t.queue) && n < most && (n == 0 || size+t.queue[n].size <= r.o.EntryBytes) {
			c := t.queue[n]
			for i, x := range c.contents {
				t.st.place(x, place{t.log.id, t.next, int32(len(rec.Contents))})
				rec.Contents = append(rec.Contents, c.raw[i])
			}
			if rows != nil {
				c.nameContents()
				if err := t.st.index(rows, c.proto); err != nil {
					rows.cancel()
					r.fail(t, err)
					return nil, nil, nil
				}
			}
			rec.Changes = append(rec.Changes, c.proto)
			rec.AtMs = c.clock
			size += c.size
			n++
		}
		b.changes = t.queue[:n:n]
		t.queue = t.queue[n:]
		t.queueBytes -= int64(size)
		first += int64(n)
		t.next++
		t.flying = append(t.flying, b)
		records, batch = append(records, rec), append(batch, b)
	}
	if rows != nil {
		if err := rows.commit(); err != nil {
			r.fail(t, err)
			return nil, nil, nil
		}
	}
	return records, batch, t.log.appender
}

// nameContents writes the place of its content into each row. All of them have one by
// now: a change goes out after those that brought them.
func (c *change) nameContents() {
	var puts []*bkpb.Row
	switch kind := c.proto.Kind.(type) {
	case *bkpb.Change_Write:
		puts = kind.Write.Puts
	case *bkpb.Change_Plain:
		puts = kind.Plain.Puts
	}
	for _, p := range puts {
		if len(p.Content) > 0 {
			x := c.used[contentKey(p.Content)]
			p.Place = &bkpb.Place{Ledger: int64(x.at.ledger), Entry: x.at.entry, Index: x.at.index, Size: int32(x.size)}
		}
	}
}

// receive hears which entries are saved. Each ledger of the term has its turn.
func (r *Range) receive(t *term) {
	for {
		r.mu.Lock()
		log := t.log
		r.mu.Unlock()
		for {
			last, err := log.appender.Recv()
			if r.saved(t, log.id, last, err) {
				break
			}
		}
		if t.ctx.Err() != nil {
			return
		}
	}
}

// saved notes that the entries up to last are saved. It reports whether the
// ledger is finished.
func (r *Range) saved(t *term, log LedgerID, last int64, err error) (finished bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if t.err != nil {
		return true
	}
	if t.log.id != log { // the range has gone on to the next one, so all was saved
		return true
	}
	if err != nil {
		if errors.Is(err, io.EOF) {
			err = fmt.Errorf("bookkeeper: append: %w", err)
		}
		r.fail(t, err)
		return true
	}
	n := 0
	for n < len(t.flying) && t.flying[n].entry <= last {
		for _, c := range t.flying[n].changes {
			for _, x := range c.contents {
				if x.refs > 0 || t.st.disk != nil {
					t.st.cache.use(x, true)
				}
			}
			if u := t.st.users[userlog.UserID(c.proto.User)]; u.last == c {
				u.last = nil
			}
			close(c.saved)
		}
		r.o.Metrics.appends.Observe(time.Since(t.flying[n].sent).Seconds())
		n++
	}
	if n > 0 {
		clear(t.flying[:n])
		t.flying = t.flying[n:]
		t.signal()
		t.moves()
	}
	return false
}
