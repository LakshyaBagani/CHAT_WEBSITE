package audit

import (
	"slices"
	"testing"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/evidence"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/talk"
)

// Each kind of message is counted, and actions are no messages of the plan. A lost
// action is a loss like any other; a deleted message is none.
func TestFamilies(t *testing.T) {
	shape, all := history(t)
	old := audit(t, save(t, shape, all))
	if old.Families != nil {
		t.Errorf("evidence without marks has families: %+v", old.Families)
	}
	kinds := []talk.Family{talk.Text, talk.Photo, talk.Delete, talk.React}
	want, i := map[talk.Family]*Family{}, 0
	of := map[[2]uint32]talk.Family{}
	for k, r := range all {
		switch r.Kind {
		case evidence.Planned:
			f := kinds[i%len(kinds)]
			i++
			of[[2]uint32{r.User, r.Seq}] = f
			all[k].Extra = talk.Mark(f, 1000+i)
			if want[f] == nil {
				want[f] = &Family{}
			}
			want[f].Planned++
			want[f].Confirmed++
			want[f].Bytes += int64(1000 + i)
		case evidence.Received:
			want[of[[2]uint32{r.Other, r.Seq}]].Copies++
		}
	}
	// Nobody gets a second tick for an action, not even if it is the last thing in a
	// chat.
	type chat struct{ from, to, group uint32 }
	last := map[chat]uint32{}
	for _, r := range all {
		if r.Kind == evidence.Received && !of[[2]uint32{r.Other, r.Seq}].Action() {
			c := chat{r.Other, r.User, r.Group}
			last[c] = max(last[c], r.Seq)
		}
	}
	shorter, tick := 0, -1
	all = slices.DeleteFunc(all, func(r evidence.Record) bool {
		return r.Kind == evidence.Ticked && last[chat{r.User, r.Other, r.Group}] == 0
	})
	for k, r := range all {
		if seq := last[chat{r.User, r.Other, r.Group}]; r.Kind == evidence.Ticked && seq < r.Seq {
			all[k].Seq = seq
			shorter++
		} else if r.Kind == evidence.Ticked {
			tick = k
		}
	}
	if shorter == 0 {
		t.Fatal("no chat ends with an action, so this test shows nothing")
	}
	compare := func(r *Report) {
		t.Helper()
		if len(r.Families) != len(kinds) {
			t.Errorf("%d families", len(r.Families))
		}
		for f, w := range want {
			if got := r.Families[f.String()]; got == nil || *got != *w {
				t.Errorf("%s: %+v, want %+v", f, got, w)
			}
		}
	}
	r := audit(t, save(t, shape, all))
	compare(r)
	originals := want[talk.Text].Planned + want[talk.Photo].Planned
	copies := want[talk.Text].Copies + want[talk.Photo].Copies
	if r.Verdict != Pass || r.Planned != originals || r.Confirmed != originals || r.Expected != copies || r.Arrived != copies {
		t.Errorf("want %d messages with %d copies: %+v", originals, copies, r)
	}
	if r = audit(t, save(t, shape, slices.Delete(slices.Clone(all), tick, tick+1))); r.Verdict != Fail || r.MissingTicks != 1 {
		t.Errorf("a lost tick: %+v", r)
	}
	for k, x := range all {
		if x.Kind == evidence.Received && of[[2]uint32{x.Other, x.Seq}] == talk.React {
			all = append(all[:k:k], all[k+1:]...)
			break
		}
	}
	want[talk.React].Copies--
	want[talk.React].Missing++
	r = audit(t, save(t, shape, all))
	compare(r)
	if r.Verdict != Fail || r.Missing != 1 || r.Expected != copies {
		t.Errorf("a lost reaction: %+v", r)
	}
}
