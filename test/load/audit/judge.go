package audit

import (
	"cmp"
	"fmt"
	"os"
	"slices"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/evidence"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/fleet"
)

// sent is one written message and its outcome.
type sent struct {
	to      uint32
	group   uint32
	planned bool
	saved   bool
	refused bool
	unsent  bool
	copies  []row
}

type key struct{ from, seq uint32 }

// judge compares one part.
func judge(in Input, path string) (*Report, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("audit: %w", err)
	}
	r := &Report{}
	messages := map[key]*sent{}
	at := func(w row) *sent {
		k := key{w.from, w.seq}
		m := messages[k]
		if m == nil {
			m = &sent{}
			messages[k] = m
		}
		return m
	}
	for ; len(raw) >= rowSize; raw = raw[rowSize:] {
		w := decode(raw)
		if evidence.Kind(w.kind) == evidence.Received && w.flags&evidence.WrongID != 0 {
			r.Unknown++
			r.example("unknown message", w)
			continue
		}
		m := at(w)
		switch evidence.Kind(w.kind) {
		case evidence.Planned:
			m.planned, m.to, m.group = true, w.user, w.group
		case evidence.Ack:
			m.saved = true
		case evidence.Refused:
			m.refused = true
		case evidence.Unsent:
			m.unsent = true
		case evidence.Received:
			m.copies = append(m.copies, w)
		}
	}
	chains := map[chain][]row{}
	for k, m := range messages {
		r.message(in, k, m, chains)
	}
	for _, rows := range chains {
		r.order(rows)
	}
	return r, nil
}

func (r *Report) example(what string, w row) {
	if len(r.Examples) < maxExamples {
		r.Examples = append(r.Examples, Example{What: what, From: int(w.from), Seq: w.seq, User: int(w.user), Group: int(w.group) - 1, At: w.at})
	}
}

// chain is what one person gets from one sender in one chat.
type chain struct{ user, from, group uint32 }

func (r *Report) message(in Input, k key, m *sent, chains map[chain][]row) {
	if !m.planned {
		r.Unknown++
		for _, c := range m.copies {
			r.example("unknown message", c)
		}
		return
	}
	r.Planned++
	switch {
	case m.saved:
		r.Confirmed++
	case m.refused:
		r.Refused++
	default: // also when a worker died and could not say so
		r.Unsent++
	}

	recipients := in.Shape.Recipients(fleet.Message{From: fleet.User(k.from), To: fleet.User(m.to), Group: fleet.Group(m.group) - 1})
	arrived := make(map[uint32]bool, len(recipients))
	expected := make(map[uint32]bool, len(recipients))
	for _, u := range recipients {
		expected[uint32(u)] = true
	}
	for _, c := range m.copies {
		switch {
		case !expected[c.user] || c.group != m.group:
			r.Wrong++
			r.example("wrong recipient", c)
		case c.flags&evidence.Repeated != 0:
			r.Resent++
		case arrived[c.user]:
			r.Duplicates++
			r.example("shown twice", c)
		default:
			arrived[c.user] = true
			r.Arrived++
			switch {
			case c.flags&evidence.Overdue != 0:
				r.Overdue++
			case c.flags&evidence.CatchUp != 0:
				r.ArrivedLate++
			}
			chains[chain{c.user, k.from, m.group}] = append(chains[chain{c.user, k.from, m.group}], c)
		}
	}

	if !m.saved {
		// The answer can be lost after the message was saved. Then everybody must
		// have it, or nobody.
		switch judged := r.judged(in, recipients); {
		case len(arrived) == 0:
		case len(arrived) < judged:
			r.PartlyArrived++
			r.example("only some got it", row{from: k.from, seq: k.seq, group: m.group})
			fallthrough
		default:
			if !m.refused {
				r.SavedSilently++
			}
		}
		if m.refused && len(arrived) > 0 {
			r.Wrong += int64(len(arrived))
			r.example("arrived although it was refused", row{from: k.from, seq: k.seq, group: m.group})
		}
		return
	}
	for _, u := range recipients {
		if !in.CaughtUp && in.Shape.Offline(u) {
			continue
		}
		r.Expected++
		if !arrived[uint32(u)] {
			r.Missing++
			r.example("missing", row{from: k.from, seq: k.seq, user: uint32(u), group: m.group})
		}
	}
}

// judged is how many of the people must have got something by now.
func (r *Report) judged(in Input, recipients []fleet.User) int {
	n := 0
	for _, u := range recipients {
		if in.CaughtUp || !in.Shape.Offline(u) {
			n++
		}
	}
	return n
}

// order checks what the app would show. It sorts a chat by the time of saving,
// so a chain is wrong if these times do not grow with it. An app holds a message
// back for a while if it knows that the one before is missing. The backend can
// leave that out: then the app shows it at once.
func (r *Report) order(rows []row) {
	slices.SortFunc(rows, func(a, b row) int { return cmp.Compare(a.seq, b.seq) })
	for i := 1; i < len(rows); i++ {
		w, before := rows[i], rows[i-1]
		late := before.at - w.at
		switch {
		case w.extra < before.extra:
			r.OutOfOrder++
			r.example("saved in the wrong order", w)
		case late <= 0:
		case w.prev == before.seq && late <= hold:
			r.Rearranged++
		default:
			r.OutOfOrder++
			r.example("the message before came too late", w)
		}
	}
}
