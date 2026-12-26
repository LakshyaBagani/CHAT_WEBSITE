package audit

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/evidence"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/fleet"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
)

const run = 77

// history is what happened in a small run without any mistake.
func history(t *testing.T) (fleet.Shape, []evidence.Record) {
	t.Helper()
	line, err := plan.New(plan.Small, plan.Options{})
	if err != nil {
		t.Fatal(err)
	}
	s := fleet.ShapeFor(line, 1, 2, 1)
	if err := s.Check(); err != nil {
		t.Fatal(err)
	}
	var all []evidence.Record
	seqs := map[fleet.User]uint32{}
	type chat struct {
		from  fleet.User
		to    fleet.User
		group fleet.Group
	}
	last := map[chat]uint32{}
	for n := range uint64(3000) {
		m, ok := s.Next(n, 300, 60, fleet.NoSkew)
		if !ok {
			t.Fatal("no message")
		}
		seqs[m.From]++
		seq := seqs[m.From]
		c := chat{m.From, m.To, m.Group}
		at := int64(n+1) * 1000
		r := evidence.Record{User: uint32(m.From), Other: uint32(m.To), Seq: seq, Prev: last[c], Group: uint32(m.Group + 1), At: at, Due: at}
		last[c] = seq
		r.Kind = evidence.Planned
		all = append(all, r)
		r.Kind, r.Extra = evidence.Ack, int64(n)
		all = append(all, r)
		for _, u := range s.Recipients(m) {
			r := evidence.Record{Kind: evidence.Received, User: uint32(u), Other: uint32(m.From), Seq: seq, Prev: r.Prev, Group: r.Group, At: at + 500, Extra: int64(n)}
			if s.Offline(u) {
				r.Flags = evidence.CatchUp
				r.At += 1 << 40
			}
			all = append(all, r)
		}
	}
	return s, all
}

// save writes the records as the workers would.
func save(t *testing.T, s fleet.Shape, all []evidence.Record) Input {
	t.Helper()
	dir := t.TempDir()
	in := Input{Dir: dir, Scratch: t.TempDir(), Run: run, Shape: s, CaughtUp: true}
	writers := make([]*evidence.Writer, s.Workers())
	for i := range writers {
		w, err := evidence.NewWriter(filepath.Join(dir, "worker"), run, i)
		if err != nil {
			t.Fatal(err)
		}
		writers[i] = w
	}
	for _, r := range all {
		writers[s.Owner(fleet.User(r.User))].Add(r)
	}
	for _, w := range writers {
		sum, err := w.Close()
		if err != nil {
			t.Fatal(err)
		}
		in.Summaries = append(in.Summaries, sum)
	}
	return in
}

func audit(t *testing.T, in Input) *Report {
	t.Helper()
	r, err := Run(in)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func TestNothingWrong(t *testing.T) {
	s, all := history(t)
	r := audit(t, save(t, s, all))
	if r.Verdict != Pass || r.Planned != 3000 || r.Confirmed != 3000 || r.Expected != r.Arrived || r.Expected < 9000 {
		t.Errorf("%+v", r)
	}
	if r.ArrivedLate == 0 {
		t.Error("nothing for the offline users")
	}
}

// The audit must find each kind of mistake, and only that one.
func TestMistakesAreFound(t *testing.T) {
	s, all := history(t)
	find := func(f func(evidence.Record) bool) int {
		for i, r := range all {
			if f(r) {
				return i
			}
		}
		t.Fatal("no such record")
		return 0
	}
	received := func(r evidence.Record) bool { return r.Kind == evidence.Received && !s.Offline(fleet.User(r.User)) }
	inGroup := func(r evidence.Record) bool { return received(r) && r.Group > 0 }
	follows := func(r evidence.Record) bool { return received(r) && r.Prev > 0 }
	type change func(all []evidence.Record) []evidence.Record
	drop := func(i int) change {
		return func(all []evidence.Record) []evidence.Record { return append(all[:i:i], all[i+1:]...) }
	}
	edit := func(i int, f func(*evidence.Record)) change {
		return func(all []evidence.Record) []evidence.Record { f(&all[i]); return all }
	}
	again := func(i int, f func(*evidence.Record)) change {
		return func(all []evidence.Record) []evidence.Record {
			r := all[i]
			f(&r)
			return append(all, r)
		}
	}
	none := func(*evidence.Record) {}
	ackOf := func(i int) int {
		return find(func(r evidence.Record) bool {
			return r.Kind == evidence.Ack && r.User == all[i].Other && r.Seq == all[i].Seq
		})
	}
	first, group, second := find(received), find(inGroup), find(follows)

	for _, c := range []struct {
		name   string
		change change
		want   func(*Report) int64
		then   Verdict
	}{
		{"missing copy", drop(first), func(r *Report) int64 { return r.Missing }, Fail},
		{"missing copy in a group", drop(group), func(r *Report) int64 { return r.Missing }, Fail},
		{"shown twice", again(first, none), func(r *Report) int64 { return r.Duplicates }, Fail},
		{"sent again but recognised", again(first, func(r *evidence.Record) { r.Flags |= evidence.Repeated }), func(r *Report) int64 { return r.Resent }, Pass},
		{"wrong person", again(group, func(r *evidence.Record) { r.User = 299 }), func(r *Report) int64 { return r.Wrong }, Fail},
		{"nobody wrote it", again(first, func(r *evidence.Record) { r.Seq = 9999 }), func(r *Report) int64 { return r.Unknown }, Fail},
		{"foreign id", again(first, func(r *evidence.Record) { r.Flags |= evidence.WrongID }), func(r *Report) int64 { return r.Unknown }, Fail},
		{"wrong order of saving", edit(second, func(r *evidence.Record) { r.Extra = -1 }), func(r *Report) int64 { return r.OutOfOrder }, Fail},
		{"came much too early", edit(second, func(r *evidence.Record) { r.At -= 60_000_000 }), func(r *Report) int64 { return r.OutOfOrder }, Fail},
		{"came a little too early", edit(second, func(r *evidence.Record) { r.At -= 5_000_000 }), func(r *Report) int64 { return r.Rearranged }, Pass},
		{"came a little too early, and the app could not know", edit(second, func(r *evidence.Record) { r.At, r.Prev = r.At-5_000_000, 0 }), func(r *Report) int64 { return r.OutOfOrder }, Fail},
		{"came only at the next connection", edit(first, func(r *evidence.Record) { r.Flags = evidence.CatchUp | evidence.Overdue }), func(r *Report) int64 { return r.Overdue }, Pass},
		{"saved, but the answer was lost", drop(ackOf(first)), func(r *Report) int64 { return r.SavedSilently }, Pass},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := audit(t, save(t, s, c.change(append([]evidence.Record(nil), all...))))
			if c.want(r) != 1 || r.Verdict != c.then {
				t.Errorf("found %d, verdict %s %v", c.want(r), r.Verdict, r.Why)
			}
		})
	}

	t.Run("no known outcome", func(t *testing.T) {
		i := first
		var kept []evidence.Record
		for _, r := range all {
			about := r.Kind == evidence.Ack && r.User == all[i].Other || r.Kind == evidence.Received && r.Other == all[i].Other
			if !about || r.Seq != all[i].Seq {
				kept = append(kept, r)
			}
		}
		if r := audit(t, save(t, s, kept)); r.Verdict != Fail || r.Unsent != 1 || r.SavedSilently != 0 {
			t.Errorf("%+v", r)
		}
	})
	t.Run("only some of a group", func(t *testing.T) {
		kept := append([]evidence.Record(nil), all...)
		kept = drop(ackOf(group))(kept)
		at := group
		if ackOf(group) < group {
			at--
		}
		if r := audit(t, save(t, s, drop(at)(kept))); r.Verdict != Fail || r.PartlyArrived != 1 {
			t.Errorf("%+v", r)
		}
	})
}

func TestHolesInTheEvidence(t *testing.T) {
	s, all := history(t)
	for name, damage := range map[string]func(t *testing.T, in *Input){
		"a missing file": func(t *testing.T, in *Input) {
			if err := os.Remove(filepath.Join(in.Dir, "worker", evidence.Name(1, 0))); err != nil {
				t.Fatal(err)
			}
		},
		"a file that is cut off": func(t *testing.T, in *Input) {
			if err := os.Truncate(filepath.Join(in.Dir, "worker", evidence.Name(0, 0)), 4000); err != nil {
				t.Fatal(err)
			}
		},
		"a worker that never finished": func(_ *testing.T, in *Input) { in.Summaries = in.Summaries[1:] },
		"fewer records than written":   func(_ *testing.T, in *Input) { in.Summaries[0].Records++ },
		"no catching up":               func(_ *testing.T, in *Input) { in.CaughtUp = false },
	} {
		t.Run(name, func(t *testing.T) {
			in := save(t, s, all)
			damage(t, &in)
			if r := audit(t, in); r.Verdict != Invalid || len(r.Why) == 0 {
				t.Errorf("verdict %s %v", r.Verdict, r.Why)
			}
		})
	}
}
