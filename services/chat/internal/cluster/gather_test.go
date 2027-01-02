package cluster

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
)

// stored is a place for entries that takes its time, and can fail.
type stored struct {
	saved map[userlog.UserID]int
	fails map[userlog.UserID]error
}

func (s *stored) gatherer() *gatherer {
	return &gatherer{
		merge: func(list []*chatv1.LogEntry) *chatv1.LogEntry { return list[0] },
		save: func(_ context.Context, u userlog.UserID, _ *chatv1.LogEntry) (func() (any, error), error) {
			return func() (any, error) {
				time.Sleep(time.Second)
				if err := s.fails[u]; err != nil {
					return nil, err
				}
				s.saved[u]++
				return nil, nil
			}, nil
		},
	}
}

// The giver finishes its task when it gets this answer. So nobody may get one before
// the ticks are saved, and everybody must hear when they are not.
func TestTicksAreAnsweredWhenTheyAreSaved(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ann, bob, broken := userlog.UserID(uuid.New()), userlog.UserID(uuid.New()), errors.New("the log is closed")
		s := &stored{saved: map[userlog.UserID]int{}, fails: map[userlog.UserID]error{bob: broken}}
		g := s.gatherer()
		answers := make(chan error, 3)
		for range 2 {
			wait, ok := g.add(t.Context(), ann, &chatv1.LogEntry{})
			if !ok {
				t.Fatal("refused")
			}
			go func() {
				_, err := wait()
				if s.saved[ann] != 1 {
					t.Errorf("an answer, but ann's ticks were saved %d times", s.saved[ann])
				}
				answers <- err
			}()
		}
		time.Sleep(gatherTicks + 500*time.Millisecond) // they are on their way to the store
		if len(answers) > 0 {
			t.Error("an answer before the ticks are saved")
		}
		wait, _ := g.add(t.Context(), bob, &chatv1.LogEntry{})
		if _, err := wait(); !errors.Is(err, broken) {
			t.Errorf("bob's ticks were not saved, but the answer is %v", err)
		}
		for range 2 {
			if err := <-answers; err != nil {
				t.Error(err)
			}
		}
		g.running.Wait()
		if g.held != 0 {
			t.Errorf("%d entries are still counted", g.held)
		}
	})
}

func TestAFullGathererTakesNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		u := userlog.UserID(uuid.New())
		g := (&stored{saved: map[userlog.UserID]int{}}).gatherer()
		for range maxGathered {
			if _, ok := g.add(t.Context(), u, &chatv1.LogEntry{}); !ok {
				t.Fatal("refused before it is full")
			}
		}
		if _, ok := g.add(t.Context(), u, &chatv1.LogEntry{}); ok {
			t.Error("more than the limit")
		}
		g.running.Wait()
		if _, ok := g.add(t.Context(), u, &chatv1.LogEntry{}); !ok {
			t.Error("still full after everything was saved")
		}
		g.running.Wait()
	})
}

// A server that stops still gets calls. Ticks that come now are saved one by one, and
// those that wait are saved before the log closes.
func TestAStoppedGathererTakesNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		u := userlog.UserID(uuid.New())
		s := &stored{saved: map[userlog.UserID]int{}}
		g := s.gatherer()
		if _, ok := g.add(t.Context(), u, &chatv1.LogEntry{}); !ok {
			t.Fatal("refused")
		}
		stopped := make(chan struct{})
		go func() { defer close(stopped); g.stop() }()
		synctest.Wait()
		if _, ok := g.add(t.Context(), u, &chatv1.LogEntry{}); ok {
			t.Error("ticks were taken while it stops")
		}
		<-stopped
		if s.saved[u] != 1 || g.held != 0 {
			t.Errorf("stopped after %d of 1 entries were saved, %d are still counted", s.saved[u], g.held)
		}
	})
}

// One log that takes long must not hide that the other entries of a call are saved, so
// the answer comes before the giver stops waiting. The ticks are saved all the same.
func TestTicksDoNotOutlastTheCall(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		u := userlog.UserID(uuid.New())
		s := &stored{saved: map[userlog.UserID]int{}}
		g := s.gatherer()
		ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
		defer cancel()
		start := time.Now()
		wait, _ := g.add(ctx, u, &chatv1.LogEntry{})
		if _, err := wait(); !errors.Is(err, context.DeadlineExceeded) || time.Since(start) != 500*time.Millisecond {
			t.Errorf("%v after %v, want the end of the call after 500ms", err, time.Since(start))
		}
		g.stop()
		if s.saved[u] != 1 {
			t.Errorf("saved %d times, want 1", s.saved[u])
		}
	})
}
