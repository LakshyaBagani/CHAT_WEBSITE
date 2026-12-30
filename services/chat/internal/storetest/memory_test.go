package storetest

import (
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/actor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
)

func TestMemory(t *testing.T) {
	t.Parallel()
	Run(t, NewMemory(time.Now))
}

// An old master cleans up while the new one loads.
func TestWriteBetweenTheReads(t *testing.T) {
	t.Parallel()
	m, u := NewMemory(time.Now), userlog.UserID(uuid.New())
	if err := m.WritePlain(t.Context(), u, userlog.PlainWrite{Entries: ticks("a", 1, 2, 3)}); err != nil {
		t.Fatal(err)
	}
	m.Between = func(string) {
		late := userlog.PlainWrite{Burnt: []userlog.Gap{{After: 1, Before: 3}}, Finished: map[userlog.Work]int64{userlog.WorkIDs: 3}}
		if err := m.WritePlain(t.Context(), u, late); err != nil {
			t.Error(err)
		}
	}
	rows, err := m.LoadPlain(t.Context(), u)
	if err != nil || len(rows.Entries) != 2 || rows.Finished[userlog.WorkIDs] != 0 {
		t.Errorf("loaded %+v, %v; want the entries of after the write and the numbers of before it", rows, err)
	}
}

// A delete that arrives late does not take a hint along that was written after it.
func TestLateEndOfAHint(t *testing.T) {
	t.Parallel()
	m, u := NewMemory(time.Now), userlog.UserID(uuid.New())
	var late func() error
	m.Around = func(operation string, do func() error) error {
		if operation == "delete_hints" && late == nil {
			late = do
			return actor.ErrUnknown
		}
		return do()
	}
	if err := m.PutHint(t.Context(), u, 5); err != nil {
		t.Fatal(err)
	}
	if err := m.DeleteHints(t.Context(), u, 5); !errors.Is(err, actor.ErrUnknown) {
		t.Fatal(err)
	}
	if err := errors.Join(m.PutHint(t.Context(), u, 5), late()); err != nil || m.Hints(u) != 1 {
		t.Errorf("%d hints, %v", m.Hints(u), err)
	}
	if err := m.DeleteHints(t.Context(), u, 5); err != nil || m.Hints(u) != 0 {
		t.Errorf("%d hints are left, %v", m.Hints(u), err)
	}
}

func TestGroupsInMemory(t *testing.T) {
	t.Parallel()
	m := NewMemory(time.Now)
	RunGroups(t, m, Groups{m}, m, m)
}
