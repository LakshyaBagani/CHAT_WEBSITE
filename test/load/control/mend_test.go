package control

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/monitor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/repair"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/search"
)

// An order that State gives is written down with its reason, and all of it can be
// played again.
func TestRepairsAreInTheJournal(t *testing.T) {
	t.Parallel()
	a := questing(t, &script{}, time.Minute, hold("first", plan.Rising, 5, time.Hour))
	var err error
	if a.journal, _, _, err = openJournal(a.out.dir); err != nil {
		t.Fatal(err)
	}
	gone := repair.Case{Kind: repair.Stopped, Target: repair.Target{Host: "app-1", Service: "chat-1"}, Why: "chat-1 has ended", Since: time.Minute}
	up := map[string]monitor.Members{"chat": {Up: 2, All: 3}}
	var orders []repair.Order
	finds := 0
	for i := range 40 {
		in := repair.Input{At: time.Minute + time.Duration(i)*10*time.Second, Calm: true, Up: map[string]monitor.Members{"chat": {Up: 3, All: 3}}}
		if len(orders) < 2 {
			in.Cases, in.Up, in.Calm = []repair.Case{gone}, up, false
		}
		if n := len(orders); n > 0 {
			in.Result = &repair.Result{Token: orders[n-1].Token, Status: repair.Done, Text: "started"}
		}
		d := a.treat(in)
		if d.Order != nil {
			orders = append(orders, *d.Order)
		}
		if d.Find != nil {
			finds++
		}
	}
	if len(orders) != 2 || orders[0].Document != repair.Diagnose || orders[1].Document != repair.Restart || a.quest.hold != "" || a.lame() != "" {
		t.Errorf("%+v, hold %q, %q", orders, a.quest.hold, a.lame())
	}
	_ = a.journal.close()
	_ = a.out.close()
	raw, err := os.ReadFile(filepath.Join(a.out.dir, RepairsFile))
	for text, want := range map[string]int{`"what":"an order is sent"`: 2, `"what":"the order is done"`: 2, `"what":"the load may grow again"`: 1, `"case":{`: 1} {
		if n := strings.Count(string(raw), text); n != want || err != nil {
			t.Errorf("%s is there %d times, not %d: %s, %v", text, n, want, raw, err)
		}
	}

	b := questing(t, &script{}, time.Minute)
	_, entries, _ := reopened(t, a.out.dir)
	if odd := b.replay(entries); odd != "" || !same(a.quest.mending, b.quest.mending) {
		t.Errorf("%q\n%+v\n%+v", odd, a.quest.mending, b.quest.mending)
	}
}

// What cannot be decided is not asked: a repair would be given up for good.
func TestWhenNothingIsRepaired(t *testing.T) {
	for name, c := range map[string]struct {
		change func(r *run)
		ok     bool
	}{
		"all is well":            {func(*run) {}, true},
		"the load has ended":     {func(r *run) { r.quest.idle = true }, false},
		"old numbers":            {func(r *run) { r.quest.seen = time.Now().Add(-2 * time.Minute) }, false},
		"no money, and no order": {func(r *run) { r.quest.poor = "no money" }, false},
		"no money for an order":  {func(r *run) { r.quest.poor, r.quest.hold = "no money", "chat-1 is started again" }, true},
	} {
		r := questing(t, &script{}, time.Minute, hold("first", plan.Rising, 5, time.Hour))
		r.Watch, r.quest.seen = &seer{}, time.Now()
		c.change(r)
		in, ok := r.symptoms()
		if ok != c.ok || in.Calm || ok && in.Stop != r.quest.poor {
			t.Errorf("%s: %v, %+v", name, ok, in)
		}
	}
}

// The load does not grow while something is repaired, and not after it was given up.
func TestRepairsAndTheRoom(t *testing.T) {
	r := questing(t, &script{}, time.Minute, hold("first", plan.Rising, 5, time.Hour))
	r.quest.treated(repair.Input{}, repair.Decision{Hold: "chat-1 is started again"})
	if room := r.room(); room.Hold == "" || room.Full != "" {
		t.Errorf("%+v", room)
	}
	r.quest.treated(repair.Input{}, repair.Decision{GiveUp: "chat-1 is not well"})
	r.quest.treated(repair.Input{}, repair.Decision{})
	r.quest.hold = "" // the rest is about the time in which it was broken
	r.quest.treated(repair.Input{At: 100 * time.Second, Cases: []repair.Case{
		{Kind: repair.Overload, Since: 20 * time.Second}, {Kind: repair.Stopped, Since: 70 * time.Second}, {Kind: repair.Unreachable, Since: 90 * time.Second},
	}}, repair.Decision{Hold: "chat-1 is started again"})
	r.quest.treated(repair.Input{At: 110 * time.Second}, repair.Decision{Hold: "chat-1 is started again"})
	if b := r.room().Broken; b.From != 70*time.Second {
		t.Errorf("it was broken from %v", b.From)
	}
	r.quest.treated(repair.Input{At: 190 * time.Second}, repair.Decision{})
	r.quest.treated(repair.Input{At: 300 * time.Second}, repair.Decision{})
	if b := r.room().Broken; b != (search.Span{From: 70 * time.Second, To: 190 * time.Second}) {
		t.Errorf("it was broken in %+v", b)
	}
	if room := r.room(); room.Hold != "" || room.Full != "chat-1 is not well" || room.Ceiling != search.Down || r.lame() == "" {
		t.Errorf("%+v, %q", room, r.lame())
	}
	r = questing(t, &script{}, time.Minute, hold("first", plan.Rising, 5, time.Hour))
	if r.quest.treated(repair.Input{Stop: "no money"}, repair.Decision{GiveUp: "no money"}); r.lame() != "" {
		t.Error("that nothing may be repaired is no failure of the backend")
	}
}

// silentOperator never answers.
type silentOperator struct{ sent, found int }

func (o *silentOperator) Send(ctx context.Context, _ repair.Order) (repair.Result, error) {
	o.sent++
	return repair.Result{}, context.DeadlineExceeded
}

func (o *silentOperator) Find(ctx context.Context, _ repair.Order) (repair.Result, error) {
	o.found++
	return repair.Result{}, context.DeadlineExceeded
}

func TestAnUnclearOrderIsOnlyLookedUp(t *testing.T) {
	t.Parallel()
	r := questing(t, &script{}, time.Minute, hold("first", plan.Rising, 5, time.Hour))
	r.pace.mend = 10 * time.Millisecond
	o := &silentOperator{}
	r.Operator, r.quest.mending = o, &nurse{}
	r.quest.state.Up = map[string]monitor.Members{"chat": {Up: 2, All: 3}}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	r.mend(ctx)
	if o.sent != 1 || o.found < 4 || r.lame() == "" {
		t.Errorf("sent %d times, looked up %d times, %q", o.sent, o.found, r.lame())
	}
}

// reopened opens the journal of a run that has ended. If another test starts a program
// at this moment, that has all open files until it runs, and so the lock.
func reopened(t *testing.T, dir string) (j *journal, entries []entry, gap string) {
	t.Helper()
	for end := time.Now().Add(5 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		j, entries, gap, err := openJournal(dir)
		if err == nil {
			return j, entries, gap
		}
		if !errors.Is(err, errPlayed) || time.Now().After(end) {
			t.Fatal(err)
		}
	}
}
