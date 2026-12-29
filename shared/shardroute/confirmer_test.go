package shardroute

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

// fakeSource is a ZooKeeper that answers after a millisecond.
type fakeSource struct {
	mu        sync.Mutex
	counter   int32
	ring      int32
	masters   map[string]node
	reads     int
	checks    int
	down      error         // instead of every answer
	slow      time.Duration // for the check of the counter
	beforeAsk func()        // runs once, before the next check
}

func (f *fakeSource) wait(ctx context.Context, d time.Duration) error {
	if !pause(ctx, d) {
		return ctx.Err()
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.down
}

func (f *fakeSource) read(ctx context.Context, path string) (node, error) {
	if err := f.wait(ctx, time.Millisecond); err != nil {
		return node{}, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reads++
	switch path {
	case epochPath:
		return node{exists: true, version: f.counter}, nil
	case ringPath:
		return node{exists: true, version: f.ring}, nil
	}
	return f.masters[path], nil
}

func (f *fakeSource) checkCounter(ctx context.Context, version int32) error {
	f.mu.Lock()
	before := f.beforeAsk
	f.beforeAsk = nil
	slow := f.slow
	f.mu.Unlock()
	if before != nil {
		before()
	}
	if err := f.wait(ctx, time.Millisecond+slow); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.checks++
	if version != f.counter {
		return errConflict
	}
	return nil
}

// take makes the session with this id the master of a shard.
func (f *fakeSource) take(shard ShardID, id, epoch int64) {
	data, err := json.Marshal(masterData{Addr: "a", Instance: "a", Epoch: epoch})
	if err != nil {
		panic(err)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.counter++
	f.masters[masterPath(shard)] = node{exists: true, owner: id, data: data}
}

func (f *fakeSource) set(change func()) {
	f.mu.Lock()
	defer f.mu.Unlock()
	change()
}

func (f *fakeSource) count() (reads, checks int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.reads, f.checks
}

const ourSession = 7

func fakeTerms(t *testing.T, shards ...ShardID) (*fakeSource, []*Term) {
	f := &fakeSource{masters: map[string]node{}}
	s := &Session{timeout: 10 * time.Second, changed: make(chan struct{}), status: status{live: true}}
	s.confirms = confirmer{session: s, source: f}
	t.Cleanup(s.calls.Wait)
	var terms []*Term
	for i, shard := range shards {
		epoch := int64(i + 1)
		f.take(shard, ourSession, epoch)
		terms = append(terms, newTerm(s, s.status, ourSession, "", shard, Grant{Epoch: epoch, Ring: &Ring{}}))
	}
	return f, terms
}

func epochOf(t *Term) int64 { return t.grant.Load().Epoch }

func TestOneLookServesAllTerms(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		f, terms := fakeTerms(t, "s0", "s1", "s2", "s3")
		all := func() {
			t.Helper()
			for range 50 {
				for _, term := range terms {
					go func() {
						if err := term.Confirm(t.Context(), epochOf(term)); err != nil {
							t.Error(err)
						}
					}()
				}
			}
			time.Sleep(time.Second)
		}
		all()
		// The first caller may be alone in the first look.
		if reads, checks := f.count(); checks > 2 || reads > 2*(2+len(terms)) {
			t.Errorf("200 calls: %d reads, %d checks", reads, checks)
		}
		_, before := f.count()
		reads, _ := f.count()
		all()
		if now, checks := f.count(); now != reads || checks-before > 2 {
			t.Errorf("200 calls again: %d reads, %d checks", now-reads, checks-before)
		}
	})
}

// An answer proves only what was true after the call.
func TestALookDoesNotServeLaterCalls(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		f, terms := fakeTerms(t, "s0")
		if err := terms[0].Confirm(t.Context(), 1); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Second)
		f.set(func() { f.slow = 100 * time.Millisecond })
		first := make(chan error, 1)
		go func() { first <- terms[0].Confirm(t.Context(), 1) }()
		time.Sleep(50 * time.Millisecond) // the first look is on its way
		start := time.Now()
		if err := terms[0].Confirm(t.Context(), 1); err != nil {
			t.Error(err)
		}
		if took := time.Since(start); took < 150*time.Millisecond {
			t.Errorf("answered after %v by the look that had begun before", took)
		}
		if err := <-first; err != nil {
			t.Error(err)
		}
	})
}

func TestConfirmTellsWhoWasReplaced(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name   string
		change func(*fakeSource, *Term)
		want   error // for the first shard; the second one is always fine
	}{
		{"nothing", func(*fakeSource, *Term) {}, nil},
		{"another shard took a number", func(f *fakeSource, _ *Term) { f.take("s9", 8, 9) }, nil},
		{"another master", func(f *fakeSource, _ *Term) { f.take("s0", 8, 9) }, ErrReplaced},
		{"our own later number", func(f *fakeSource, _ *Term) { f.take("s0", ourSession, 9) }, ErrReplaced},
		{"the node is gone", func(f *fakeSource, _ *Term) {
			f.set(func() { delete(f.masters, masterPath("s0")); f.counter++ })
		}, ErrReplaced},
		{"the term has ended", func(_ *fakeSource, t *Term) { t.grant.Store(nil) }, ErrReplaced},
		{"another master while we look", func(f *fakeSource, _ *Term) {
			f.set(func() { f.beforeAsk = func() { f.take("s0", 8, 9) } })
		}, ErrReplaced},
		{"another shard while we look", func(f *fakeSource, _ *Term) {
			f.set(func() { f.beforeAsk = func() { f.take("s9", 8, 9) } })
		}, nil},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				f, terms := fakeTerms(t, "s0", "s1")
				both := func(want error) {
					t.Helper()
					var wg sync.WaitGroup
					for i, w := range []error{want, nil} {
						wg.Go(func() {
							if err := terms[i].Confirm(t.Context(), int64(i+1)); !errors.Is(err, w) {
								t.Errorf("shard %d: %v, want %v", i, err, w)
							}
						})
					}
					wg.Wait()
				}
				both(nil)
				tt.change(f, terms[0])
				both(tt.want)
				both(tt.want)
			})
		})
	}
	synctest.Test(t, func(t *testing.T) {
		f, terms := fakeTerms(t, "s0", "s1")
		f.set(func() { f.ring++; f.counter++ })
		for i, term := range terms {
			if err := term.Confirm(t.Context(), int64(i+1)); !errors.Is(err, ErrReplaced) {
				t.Errorf("somebody works with a newer ring: %v", err)
			}
		}
		if err := terms[0].Confirm(t.Context(), 5); !errors.Is(err, ErrReplaced) {
			t.Errorf("another number: %v", err)
		}
	})
}

// No answer is not the same as another master: the caller keeps its state.
func TestConfirmWithoutAnAnswer(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		f, terms := fakeTerms(t, "s0")
		term := terms[0]
		errDown := errors.New("connection lost")
		f.set(func() { f.down = errDown })
		if err := term.Confirm(t.Context(), 1); !errors.Is(err, errDown) || errors.Is(err, ErrReplaced) {
			t.Errorf("no connection: %v", err)
		}
		f.set(func() { f.down, f.slow = nil, time.Hour })
		start := time.Now()
		if err := term.Confirm(t.Context(), 1); !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, ErrReplaced) {
			t.Errorf("no answer: %v", err)
		}
		if took := time.Since(start); took > confirmLimit+confirmPause {
			t.Errorf("a look took %v", took)
		}
		ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
		defer cancel()
		start = time.Now()
		if err := term.Confirm(ctx, 1); !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, ErrReplaced) {
			t.Errorf("the caller's own limit: %v", err)
		}
		if took := time.Since(start); took != 300*time.Millisecond {
			t.Errorf("the caller waited %v", took)
		}
		f.set(func() { f.slow = 0 })
		if err := term.Confirm(t.Context(), 1); err != nil {
			t.Errorf("ZooKeeper is back: %v", err)
		}
	})
}
