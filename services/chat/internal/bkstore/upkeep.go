package bkstore

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/bkstore/bkpb"
)

// upkeep is what the maintenance goroutine of a term knows. Nobody else uses it
// once the term runs.
type upkeep struct {
	manifest   *bkpb.Manifest // as it is saved
	version    int32
	size       map[LedgerID]int64 // of ledgers that are finished
	empty      map[LedgerID]bool  // finished ones without any entry, when the range was opened
	since      int64              // bytes in finished ledgers after the checkpoint
	last       time.Time          // when the last checkpoint was made, or the range was opened
	checkpoint int64              // bytes of the last checkpoint
	cleaned    bool               // ledgers that nobody knows any more are deleted
	pauseTo    time.Time          // after a failure
	looked     time.Time          // when the manifest was found unchanged
	asked      chan chan error    // somebody wants a checkpoint now
}

// lookForOwner is how often a term looks whether somebody else has taken over.
const lookForOwner = 10 * time.Second

func (k *upkeep) start(m *bkpb.Manifest, version int32, now time.Time) {
	*k = upkeep{manifest: m, version: version, size: map[LedgerID]int64{}, empty: map[LedgerID]bool{}, last: now, looked: now, asked: make(chan chan error)}
}

// install saves a new manifest. Whoever has taken over meanwhile has changed it,
// and then this fails.
func (r *Range) install(ctx context.Context, t *term, m *bkpb.Manifest) error {
	version, err := r.putManifest(ctx, m, t.upkeep.version)
	if err != nil {
		return fmt.Errorf("bookkeeper: change the manifest: %w", err)
	}
	t.upkeep.manifest, t.upkeep.version = m, version
	return nil
}

// Checkpoint writes a checkpoint now, and deletes the ledgers that nobody needs.
func (r *Range) Checkpoint(ctx context.Context) error {
	t, err := r.open(ctx, 0)
	if err != nil {
		return err
	}
	answer := make(chan error, 1)
	select {
	case t.upkeep.asked <- answer:
	case <-t.ctx.Done():
		return t.err
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case err := <-answer:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// maintain ends ledgers, writes checkpoints and deletes old ledgers.
func (r *Range) maintain(t *term) {
	ticker := time.NewTicker(r.o.Tick)
	defer ticker.Stop()
	for {
		var answer chan error
		select {
		case <-t.ctx.Done():
			return
		case answer = <-t.upkeep.asked:
		case <-ticker.C:
		}
		err := r.upkeepOnce(t, answer != nil)
		if answer != nil {
			answer <- err
		}
		if err == nil || t.ctx.Err() != nil {
			continue
		}
		r.o.Metrics.upkeepFailures.Inc()
		if errors.Is(err, errManifest) {
			// It is not known what is saved, or somebody else is the owner now.
			r.failLocked(t, err)
			return
		}
		r.o.Log.Warn("bookkeeper: maintenance failed", "range", r.o.Name, "error", err)
		t.upkeep.pauseTo = time.Now().Add(10 * r.o.Tick)
	}
}

// errManifest means that the manifest may not be what this term thinks.
var errManifest = errors.New("the manifest is not certain")

func (r *Range) upkeepOnce(t *term, now bool) error {
	r.mu.Lock()
	t.st.tick(r.now())
	stuck := r.endIfStuck(t)
	written, since := t.logBytes, t.logSince
	r.o.Metrics.look(t)
	r.mu.Unlock()
	k := &t.upkeep
	if stuck || !now && time.Now().Before(k.pauseTo) {
		return nil
	}
	ctx := t.ctx
	if !k.cleaned {
		if err := r.deleteUnknown(ctx, t); err != nil {
			return err
		}
		k.cleaned = true
	}
	// After a handover nothing is written here any more, so nothing else would end this
	// term, and its rows would stay in memory and on the disk.
	if time.Since(k.looked) >= lookForOwner {
		if err := r.stillOwner(ctx, t); err != nil {
			return err
		}
		k.looked = time.Now()
	}
	// A checkpoint has all of the state, so without the ratio its cost for each message
	// grows with the history.
	enough := max(r.o.CheckpointBytes, int64(r.o.CheckpointRatio*float64(k.checkpoint)))
	checkpoint := now || k.since+written >= enough ||
		k.since+written > 0 && time.Since(k.last) >= r.o.CheckpointEvery
	if checkpoint || written >= r.o.RotateBytes || written > 0 && time.Since(since) >= r.o.RotateEvery {
		if err := r.rotate(ctx, t, checkpoint); err != nil {
			return err
		}
	}
	return r.collect(ctx, t)
}

// endIfStuck ends a term whose log gets no answers any more. The caller holds the mutex.
func (r *Range) endIfStuck(t *term) bool {
	stuck := len(t.flying) > 0 && time.Since(t.flying[0].sent) > r.o.AppendTimeout
	if stuck {
		r.fail(t, fmt.Errorf("bookkeeper: entry %d of ledger %d has no answer after %s", t.flying[0].entry, t.log.id, r.o.AppendTimeout))
	}
	return stuck
}

func (r *Range) edit(ctx context.Context, t *term, f func(m *bkpb.Manifest)) error {
	m := proto.CloneOf(t.upkeep.manifest)
	r.mu.Lock()
	m.ClockMs = t.st.clock
	r.mu.Unlock()
	f(m)
	if err := r.install(ctx, t, m); err != nil {
		return fmt.Errorf("%w: %w", errManifest, err)
	}
	return nil
}

// rotate goes on in a new ledger and finishes the old one. With a checkpoint, the
// state at this point is what it saves.
//
// The manifest names the new ledger before anything is in it, and the first entry
// is sent only after all of the old ledger is saved. So whoever reads both, in
// this order, has everything.
func (r *Range) rotate(ctx context.Context, t *term, checkpoint bool) error {
	next, err := r.ledgers.Create(ctx, r.labels(t.upkeep.manifest.Generation, "log"))
	if err != nil {
		return err
	}
	before := len(t.upkeep.manifest.Logs) // these are what a checkpoint replaces
	if err := r.edit(ctx, t, func(m *bkpb.Manifest) { m.Logs = append(m.Logs, int64(next)) }); err != nil {
		return err
	}
	w, err := r.logWriter(t, next)
	if err != nil {
		return err
	}

	started := time.Now()
	r.mu.Lock()
	t.paused = true
	for t.err == nil && len(t.queue)+len(t.flying) > 0 {
		moved := t.moved
		r.mu.Unlock()
		select {
		case <-moved:
		case <-t.ctx.Done():
		}
		r.mu.Lock()
	}
	if t.err != nil {
		r.mu.Unlock()
		return t.err
	}
	old, size := t.log, t.logBytes
	t.use(w)
	var snap *snapshot
	if checkpoint {
		if snap, err = t.st.snapshot(); err != nil {
			r.fail(t, err)
			r.mu.Unlock()
			return err
		}
		defer snap.close()
	}
	t.paused = false
	t.moves()
	r.mu.Unlock()
	r.o.Metrics.pauses.Observe(time.Since(started).Seconds())

	t.upkeep.size[old.id] = size
	t.upkeep.since += size
	err = r.ledgers.Seal(ctx, old.id)
	old.end() // the receiver goes on with the new ledger
	if err != nil {
		if _, _, err := r.ledgers.Recover(ctx, old.id); err != nil {
			return err
		}
	}
	if snap == nil {
		return nil
	}
	return r.checkpoint(ctx, t, snap, before)
}

// checkpoint saves a snapshot, and then lets go of all ledgers from before it that
// have no content that somebody needs. before is how many ledgers the snapshot
// replaces.
func (r *Range) checkpoint(ctx context.Context, t *term, snap *snapshot, before int) error {
	started := time.Now()
	var (
		moved, saved LedgerID
		places       map[*content]place
		bytes        int64
		rowsNeed     map[LedgerID]bool // only with rows on the disk
		err          error
	)
	if snap.disk != nil {
		saved, bytes, rowsNeed, err = r.checkpointFromDisk(ctx, t, snap)
	} else if moved, places, err = r.moveContents(ctx, t, snap); err == nil {
		saved, bytes, err = r.writeCheckpoint(ctx, t, snap, places)
	}
	if err != nil {
		return err
	}
	old := t.upkeep.manifest
	candidates := make([]LedgerID, 0, len(old.Kept)+before+1)
	for _, k := range old.Kept {
		candidates = append(candidates, LedgerID(k.Ledger))
	}
	for _, l := range old.Logs[:before] {
		candidates = append(candidates, LedgerID(l))
	}
	r.mu.Lock()
	if snap.disk != nil {
		t.st.rows = snap.rows // about: it counts only at each checkpoint
	}
	for x, at := range places {
		if x.refs > 0 {
			t.st.place(x, at)
		}
	}
	r.mu.Unlock()
	if len(places) > 0 {
		candidates = append(candidates, moved)
	}
	kept, doomed, err := r.needed(ctx, t, candidates, rowsNeed)
	if err != nil {
		return err
	}
	err = r.edit(ctx, t, func(m *bkpb.Manifest) {
		if m.HasCheckpoint {
			doomed = append(doomed, m.Checkpoint)
		}
		m.Checkpoint, m.HasCheckpoint = int64(saved), true
		m.Logs = m.Logs[before:]
		m.Kept = kept
		m.Doomed = append(m.Doomed, doomed...)
	})
	if err != nil {
		return err
	}
	t.upkeep.since, t.upkeep.last, t.upkeep.checkpoint = 0, time.Now(), bytes
	r.o.Metrics.checkpoints.Observe(time.Since(started).Seconds())
	r.o.Log.InfoContext(ctx, "bookkeeper: a checkpoint is saved", "range", r.o.Name, "ledger", int64(saved), "bytes", bytes, "change", snap.last,
		"rows", snap.rows, "contents", len(snap.contents), "moved", len(places), "kept", len(kept), "doomed", len(doomed), "took", time.Since(started))
	return nil
}

// needed divides ledgers into those with contents that somebody needs and the
// others. A content that is not needed is so because of changes that may still be
// on their way, so it waits until these are saved. With rows on the disk, rowsNeed says
// what the rows of the checkpoint need; later rows need no older ledger, see state.era.
func (r *Range) needed(ctx context.Context, t *term, ledgers []LedgerID, rowsNeed map[LedgerID]bool) (kept []*bkpb.Manifest_Kept, doomed []int64, err error) {
	r.mu.Lock()
	for _, l := range ledgers {
		if t.st.live[l] > 0 || rowsNeed[l] {
			kept = append(kept, &bkpb.Manifest_Kept{Ledger: int64(l), Bytes: t.upkeep.size[l]})
		} else {
			doomed = append(doomed, int64(l))
		}
	}
	var last *change
	if n := len(t.queue); n > 0 {
		last = t.queue[n-1]
	} else if n := len(t.flying); n > 0 {
		all := t.flying[n-1].changes
		last = all[len(all)-1]
	}
	r.mu.Unlock()
	if len(doomed) > 0 {
		err = t.wait(ctx, last)
	}
	return kept, doomed, err
}

// collect deletes ledgers that nobody needs any more.
func (r *Range) collect(ctx context.Context, t *term) error {
	ledgers := make([]LedgerID, 0, len(t.upkeep.manifest.Kept))
	for _, k := range t.upkeep.manifest.Kept {
		if t.st.disk == nil { // otherwise only a checkpoint knows what is needed
			ledgers = append(ledgers, LedgerID(k.Ledger))
		}
	}
	kept, doomed, err := r.needed(ctx, t, ledgers, nil)
	if err != nil {
		return err
	}
	if len(doomed) > 0 {
		err := r.edit(ctx, t, func(m *bkpb.Manifest) { m.Kept, m.Doomed = kept, append(m.Doomed, doomed...) })
		if err != nil {
			return err
		}
	}
	if len(t.upkeep.manifest.Doomed) == 0 {
		return nil
	}
	if err := r.stillOwner(ctx, t); err != nil {
		return err
	}
	for _, l := range t.upkeep.manifest.Doomed {
		if err := r.ledgers.Delete(ctx, LedgerID(l)); err != nil && !errors.Is(err, ErrNotThere) {
			return err
		}
		r.o.Metrics.deleted.Inc()
		r.o.Metrics.deletedBytes.Add(float64(t.upkeep.size[LedgerID(l)]))
		delete(t.upkeep.size, LedgerID(l))
	}
	r.o.Log.InfoContext(ctx, "bookkeeper: ledgers are deleted", "range", r.o.Name, "ledgers", t.upkeep.manifest.Doomed)
	return r.edit(ctx, t, func(m *bkpb.Manifest) { m.Doomed = nil })
}

func (r *Range) stillOwner(ctx context.Context, t *term) error {
	_, version, err := r.ledgers.Node(ctx, r.path())
	if err != nil {
		return err
	}
	if version != t.upkeep.version {
		return fmt.Errorf("%w: %w", errManifest, ErrFenced)
	}
	return nil
}

// deleteUnknown deletes ledgers of this range that an earlier owner made but
// never named in the manifest. That one cannot name them any more: its version of
// the manifest is old.
func (r *Range) deleteUnknown(ctx context.Context, t *term) error {
	all, err := r.ledgers.List(ctx, map[string]string{"namespace": r.o.Namespace, "range": r.o.Name})
	if err != nil {
		return err
	}
	m := t.upkeep.manifest
	known := map[LedgerID]bool{}
	if m.HasCheckpoint {
		known[LedgerID(m.Checkpoint)] = true
	}
	for _, k := range m.Kept {
		known[LedgerID(k.Ledger)] = true
	}
	for _, l := range slices.Concat(m.Logs, m.Doomed) {
		known[LedgerID(l)] = true
	}
	var unknown []LedgerID
	for _, l := range all {
		generation, err := strconv.ParseInt(l.Labels["generation"], 10, 64)
		if err == nil && generation < m.Generation && !known[l.ID] {
			unknown = append(unknown, l.ID)
		}
	}
	if len(unknown) == 0 {
		return nil
	}
	if err := r.stillOwner(ctx, t); err != nil {
		return err
	}
	for _, l := range unknown {
		if err := r.ledgers.Delete(ctx, l); err != nil && !errors.Is(err, ErrNotThere) {
			return err
		}
	}
	r.o.Metrics.unknown.Add(float64(len(unknown)))
	return nil
}
