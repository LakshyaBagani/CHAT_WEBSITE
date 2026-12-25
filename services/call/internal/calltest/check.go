package calltest

import (
	"errors"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/call/internal/call"
)

func directCall(now time.Time) call.Call {
	return call.Call{ID: NewCall(), Kind: call.Direct, Caller: NewDevice(NewUser()), Callee: call.Device{User: NewUser()},
		Video: true, Blocked: true, State: call.Ringing, StartedAt: now, RingUntil: now.Add(45 * time.Second), LookAt: now.Add(45 * time.Second)}
}

func groupCall(g call.GroupID, now time.Time) call.Call {
	caller, other := NewDevice(NewUser()), NewDevice(NewUser())
	return call.Call{ID: NewCall(), Kind: call.Group, Group: g, Caller: caller, State: call.Running, StartedAt: now,
		LookAt: now.Add(time.Minute), RoomLost: true, People: map[call.UserID]call.Person{
			caller.User: {State: call.Answered, Device: caller.ID},
			other.User:  {State: call.Inside, Device: other.ID, Session: "PA_x", Joined: now},
			NewUser():   {State: call.Rung},
		}}
}

// CheckStore checks a store. It uses new ids, so the store may have other calls.
func CheckStore(t *testing.T, s call.Store) {
	ctx, now := t.Context(), time.Now().Truncate(time.Millisecond)
	load := func(t *testing.T, id call.ID) call.Call {
		t.Helper()
		c, err := s.Load(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	create := func(t *testing.T, c call.Call) call.Call {
		t.Helper()
		if created, running, err := s.Create(ctx, c); !created || running != nil || err != nil {
			t.Fatalf("create: %v, %v, %v", created, running, err)
		}
		return load(t, c.ID)
	}

	t.Run("a call comes back as it was", func(t *testing.T) {
		if _, err := s.Load(ctx, NewCall()); !errors.Is(err, call.ErrNotFound) {
			t.Errorf("unknown call: %v", err)
		}
		answered := directCall(now)
		answered.State, answered.Callee.ID, answered.Reason = call.Over, NewDevice(answered.Callee.User).ID, call.Finished
		answered.LookAt = time.Time{}
		for _, c := range []call.Call{directCall(now), answered, groupCall(NewGroup(), now)} {
			got := create(t, c)
			c.Revision = got.Revision
			if !reflect.DeepEqual(got, c) {
				t.Errorf("got  %+v\nwant %+v", got, c)
			}
		}
	})

	t.Run("an id is used once", func(t *testing.T) {
		c := create(t, directCall(now))
		other := directCall(now)
		other.ID = c.ID
		if created, running, err := s.Create(ctx, other); created || running != nil || err != nil {
			t.Errorf("again: %v, %v, %v", created, running, err)
		}
		if load(t, c.ID).Caller != c.Caller {
			t.Error("the call was replaced")
		}
	})

	t.Run("one of many changes wins", func(t *testing.T) {
		c := create(t, directCall(now))
		var wins atomic.Int32
		var wg sync.WaitGroup
		for range 20 {
			wg.Go(func() {
				mine := c
				mine.State, mine.Callee.ID = call.Running, NewDevice(c.Callee.User).ID
				saved, err := s.Save(ctx, mine)
				if err != nil {
					t.Error(err)
				}
				if saved {
					wins.Add(1)
				}
			})
		}
		wg.Wait()
		if wins.Load() != 1 {
			t.Errorf("%d changes were saved", wins.Load())
		}
		if saved, err := s.Save(ctx, call.Call{ID: NewCall(), Kind: call.Direct, State: call.Over, StartedAt: now, Revision: 1}); saved || err != nil {
			t.Errorf("a call that does not exist: %v, %v", saved, err)
		}
	})

	t.Run("a group has one running call", func(t *testing.T) {
		g := NewGroup()
		if id, err := s.Running(ctx, g); id != nil || err != nil {
			t.Fatalf("running: %v, %v", id, err)
		}
		var wins atomic.Int32
		var wg sync.WaitGroup
		for range 10 {
			wg.Go(func() {
				created, running, err := s.Create(ctx, groupCall(g, now))
				if err != nil || created == (running != nil) {
					t.Errorf("create: %v, %v, %v", created, running, err)
				}
				if created {
					wins.Add(1)
				}
			})
		}
		wg.Wait()
		if wins.Load() != 1 {
			t.Fatalf("%d calls were created", wins.Load())
		}
		id, err := s.Running(ctx, g)
		if err != nil || id == nil {
			t.Fatalf("running: %v, %v", id, err)
		}
		first := load(t, *id)
		first.State = call.Ending
		if saved, err := s.Save(ctx, first); !saved || err != nil {
			t.Fatalf("save: %v, %v", saved, err)
		}
		if id, err := s.Running(ctx, g); id != nil || err != nil {
			t.Errorf("after the end: %v, %v", id, err)
		}
		// The end of the first call is saved again after the second one began.
		second := create(t, groupCall(g, now))
		first = load(t, first.ID)
		first.State, first.LookAt = call.Over, time.Time{}
		if saved, err := s.Save(ctx, first); !saved || err != nil {
			t.Fatalf("save: %v, %v", saved, err)
		}
		if id, err := s.Running(ctx, g); err != nil || id == nil || *id != second.ID {
			t.Errorf("running: %v, %v", id, err)
		}
	})

	t.Run("timers", func(t *testing.T) {
		// Long ago, so that they come before those of other calls.
		past := time.UnixMilli(1000)
		var ids []call.ID
		for i := range 3 {
			c := directCall(now)
			c.LookAt = past.Add(time.Duration(i) * time.Second)
			ids = append(ids, create(t, c).ID)
		}
		due := func(at time.Time, limit int, want ...call.ID) {
			t.Helper()
			got, err := s.Due(ctx, at, limit)
			if err != nil || len(got) != len(want) || len(want) > 0 && !reflect.DeepEqual(got, want) {
				t.Errorf("due: %v, %v, want %v", got, err, want)
			}
		}
		due(past.Add(-time.Millisecond), 9)
		due(past.Add(time.Second), 9, ids[0], ids[1])
		due(past.Add(time.Minute), 2, ids[0], ids[1])
		moved := load(t, ids[0])
		moved.LookAt = past.Add(time.Hour)
		ended := load(t, ids[1])
		ended.LookAt = time.Time{}
		for _, c := range []call.Call{moved, ended} {
			if saved, err := s.Save(ctx, c); !saved || err != nil {
				t.Fatalf("save: %v, %v", saved, err)
			}
		}
		due(past.Add(time.Minute), 9, ids[2])
		for _, id := range ids {
			if err := s.DropTimer(ctx, id); err != nil {
				t.Error(err)
			}
		}
		due(past.Add(2*time.Hour), 9)
	})
}
