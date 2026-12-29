package audit

import (
	"slices"
	"testing"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/evidence"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/fleet"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
)

const crowd = 300 // the others are only connected

// turnsHistory is what happened in a run in which those who are away come online
// in turns, without any mistake.
func turnsHistory(t *testing.T) (fleet.Shape, []evidence.Record) {
	t.Helper()
	const length, messages = 20 * time.Minute, 6000
	line := plan.Timeline{{Name: "all", Phase: plan.Rising, Hold: length, Level: plan.Level{Users: 400, Active: crowd, Senders: 60, Sends: 5}}}
	s := fleet.ShapeFor(line, 3, 3, 1)
	if err := s.Check(); err != nil || s.Turn == 0 {
		t.Fatalf("%+v, %v", s, err)
	}
	r := s.Rota()
	// arrives is when somebody can get a message, and whether he was away.
	arrives := func(u fleet.User, since time.Duration) (time.Duration, bool) {
		if !s.Offline(u) || r.Here(u, since, crowd) {
			return since, false
		}
		for ; since < length; since += time.Second {
			if r.Here(u, since, crowd) {
				return since, true
			}
		}
		return length + time.Minute, true // when everybody catches up
	}
	type chat struct {
		from, to fleet.User
		group    fleet.Group
	}
	var all []evidence.Record
	seqs, last := map[fleet.User]uint32{}, map[chat]uint32{}
	for n := range uint64(messages) {
		since := time.Duration(n) * length / messages
		m, ok := s.Next(n, r.Present(crowd), 60, 0, fleet.NoSkew)
		if !ok {
			t.Fatal("no message")
		}
		if m.Group < 0 {
			m.To = r.Away(m.To, since)
		}
		seqs[m.From]++
		c := chat{m.From, m.To, m.Group}
		at := since.Microseconds() + 1
		p := evidence.Record{Kind: evidence.Planned, User: uint32(m.From), Other: uint32(m.To), Seq: seqs[m.From], Group: uint32(m.Group + 1), At: at, Due: at}
		if m.Group >= 0 {
			p.Other = 0
		}
		ack := p
		ack.Kind, ack.Extra = evidence.Ack, int64(n)
		all = append(all, p, ack)
		for _, u := range s.Recipients(m) {
			when, away := arrives(u, since)
			got := evidence.Record{Kind: evidence.Received, User: uint32(u), Other: uint32(m.From), Seq: p.Seq, Prev: last[c], Group: p.Group, At: when.Microseconds() + 1, Extra: int64(n)}
			if away {
				got.Flags = evidence.CatchUp
			}
			all = append(all, got)
		}
		last[c] = p.Seq
	}
	return s, all
}

func TestMistakesInTurnsAreFound(t *testing.T) {
	s, all := turnsHistory(t)
	good := audit(t, save(t, s, all))
	if good.Verdict != Pass || good.Expected != good.Arrived || good.ArrivedLate < 500 {
		t.Fatalf("%+v", good)
	}
	end := (20 * time.Minute).Microseconds()
	find := func(what string, f func(evidence.Record) bool) int {
		i := slices.IndexFunc(all, f)
		if i < 0 {
			t.Fatal("no such record: " + what)
		}
		return i
	}
	inTurn := func(r evidence.Record) bool {
		return r.Kind == evidence.Received && r.Flags == evidence.CatchUp && r.At < end
	}
	waited := find("fetched in a turn", inTurn)
	grouped := find("fetched in a turn, of a group", func(r evidence.Record) bool { return inTurn(r) && r.Group > 0 })
	live := find("got while somebody was there for his turn", func(r evidence.Record) bool {
		return r.Kind == evidence.Received && r.Flags == 0 && s.Offline(fleet.User(r.User))
	})
	last := find("fetched at the end", func(r evidence.Record) bool { return r.Kind == evidence.Received && r.At > end })
	follows := find("fetched after another one of the same chat", func(r evidence.Record) bool { return inTurn(r) && r.Prev > 0 })

	drop := func(i int) func([]evidence.Record) []evidence.Record {
		return func(all []evidence.Record) []evidence.Record { return slices.Delete(all, i, i+1) }
	}
	edit := func(i int, f func(*evidence.Record)) func([]evidence.Record) []evidence.Record {
		return func(all []evidence.Record) []evidence.Record { f(&all[i]); return all }
	}
	again := func(i int, f func(*evidence.Record)) func([]evidence.Record) []evidence.Record {
		return func(all []evidence.Record) []evidence.Record {
			r := all[i]
			f(&r)
			return append(all, r)
		}
	}
	nextTurn := func(r *evidence.Record) { r.At += (20 * s.Turn).Microseconds() }
	missing := func(r *Report) int64 { return r.Missing }
	twice := func(r *Report) int64 { return r.Duplicates }
	wrong := func(r *Report) int64 { return r.Wrong }
	order := func(r *Report) int64 { return r.OutOfOrder }

	for _, c := range []struct {
		name   string
		change func([]evidence.Record) []evidence.Record
		want   func(*Report) int64
		then   Verdict
	}{
		{"lost, and somebody has come for it", drop(waited), missing, Fail},
		{"lost for somebody in a group", drop(grouped), missing, Fail},
		{"lost while somebody was there", drop(live), missing, Fail},
		{"lost at the end", drop(last), missing, Fail},
		{"twice in one turn", again(waited, func(*evidence.Record) {}), twice, Fail},
		{"again in the next turn", again(waited, nextTurn), twice, Fail},
		{"again in the next turn, and the app knows it", again(waited, func(r *evidence.Record) { nextTurn(r); r.Flags |= evidence.Repeated }), func(r *Report) int64 { return r.Resent }, Pass},
		{"the message before comes a turn later", edit(follows, func(r *evidence.Record) { r.At -= (20 * s.Turn).Microseconds() }), order, Fail},
		{"saved in the wrong order", edit(follows, func(r *evidence.Record) { r.Extra = -1 }), order, Fail},
		{"also for another one who is away", again(waited, func(r *evidence.Record) { r.User = uint32(s.Accounts() - 1) }), wrong, Fail},
		{"also for somebody who is only connected", again(waited, func(r *evidence.Record) { r.User, r.Flags = crowd+50, 0 }), wrong, Fail},
		{"of a group in which he is not", again(grouped, func(r *evidence.Record) { r.Group++ }), wrong, Fail},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := audit(t, save(t, s, c.change(slices.Clone(all))))
			if c.want(r) != 1 || r.Verdict != c.then {
				t.Errorf("found %d, verdict %s %v", c.want(r), r.Verdict, r.Why)
			}
			if found := r.Missing + r.Duplicates + r.Wrong + r.OutOfOrder + r.Unknown + r.PartlyArrived; c.then == Fail && found != 1 {
				t.Errorf("found %d mistakes and not only this one: %v", found, r.Why)
			}
		})
	}
}
