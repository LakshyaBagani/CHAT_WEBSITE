//go:build verify

package bkstore

import (
	"compress/gzip"
	encoded "encoding/csv"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/google/uuid"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
)

// where is what the ledgers have of one message.
type where struct {
	sender  string
	chat    string // from the sender's side
	group   bool
	own     int            // rows in the sender's log
	copies  map[string]int // rows in the logs of others, by user
	pending bool           // the task to hand it out is saved
	rows    []string       // each of them, for people
}

// line is one device of a sender in one chat, as one person sees it.
type line struct{ owner, chat, sender, device string }

// TestVerifyALeftRun reads the ledgers of a run that has ended, without taking them
// over, and compares them with the answers that its senders had. VERIFY_BRIDGE is the
// bridge, VERIFY_ORIGINALS the list of messages (originals.csv.gz), VERIFY_NAMESPACE
// the place; without it, the places are only listed. History must have been on.
func TestVerifyALeftRun(t *testing.T) {
	if os.Getenv("VERIFY_BRIDGE") == "" {
		t.Skip("set VERIFY_BRIDGE")
	}
	b, err := Dial(os.Getenv("VERIFY_BRIDGE"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = b.Close() }()
	namespace := os.Getenv("VERIFY_NAMESPACE")
	if namespace == "" {
		all, err := b.List(t.Context(), nil)
		if err != nil {
			t.Fatal(err)
		}
		for _, l := range all {
			t.Logf("LEDGER %d %s %s %s", l.ID, l.Labels["namespace"], l.Labels["range"], l.Labels["use"])
		}
		return
	}
	answers := readAnswers(t, os.Getenv("VERIFY_ORIGINALS"))
	seen, members := map[string]*where{}, map[string]map[string]bool{}
	of := func(id string) *where {
		if seen[id] == nil {
			seen[id] = &where{copies: map[string]int{}}
		}
		return seen[id]
	}
	type placed struct {
		seq      int64
		id, prev string
		owner    string
	}
	lines, gaps := map[line][]placed{}, map[string]string{}
	texts, damaged := 0, 0
	// The writer has died, so the last ledgers are not closed, and Look sees nothing of
	// those: only the writer knows how far they go. Close them as the next owner would do.
	if os.Getenv("VERIFY_RECOVER") != "" {
		all, err := b.List(t.Context(), map[string]string{"namespace": namespace})
		if err != nil {
			t.Fatal(err)
		}
		for _, l := range all {
			if l.Sealed {
				continue
			}
			last, bytes, err := b.Recover(t.Context(), l.ID)
			if err != nil {
				t.Fatalf("close ledger %d: %v", l.ID, err)
			}
			t.Logf("CLOSED ledger %d %s %s: last entry %d, %d bytes", l.ID, l.Labels["range"], l.Labels["use"], last, bytes)
		}
	}
	for _, shard := range []string{"s0", "s1"} {
		v, err := Look(t.Context(), []*Bridge{b}, namespace, shard)
		if err != nil {
			t.Fatalf("look at %s: %v", shard, err)
		}
		t.Logf("RANGE %s: %d people, %d rows, %d texts", shard, len(v.st.users), v.st.rows, len(v.st.contents))
		ofText := map[*content]string{} // the message that has it
		for id, u := range v.st.users {
			owner := uuid.UUID(id).String()
			if len(u.burnt) > 0 {
				gaps[owner[:8]] = fmt.Sprint(u.burnt)
			}
			for _, kind := range []userlog.Kind{userlog.KindMessage, kindEntry} {
				for _, r := range u.rows[kind] {
					e, err := decode[*chatv1.LogEntry](kind, r.body, nil)
					if err != nil {
						t.Fatal(err)
					}
					m := e.GetMessage()
					if m == nil {
						continue
					}
					if r.content != nil {
						ofText[r.content] = m.MessageId
					}
					w := of(m.MessageId)
					w.sender, w.group = m.SenderId, m.Chat.GetKind() == commonv1.ChatKind_CHAT_KIND_GROUP
					w.rows = append(w.rows, fmt.Sprintf("%s %s seq %d prev %s", owner[:8], kind, e.Seq, m.PrevId))
					group := m.Chat.GetKind() == commonv1.ChatKind_CHAT_KIND_GROUP
					if group {
						if members[m.Chat.Id] == nil {
							members[m.Chat.Id] = map[string]bool{}
						}
						members[m.Chat.Id][owner] = true
					}
					if owner == m.SenderId {
						w.own++
						w.chat, w.group = m.Chat.Id, group
					} else {
						w.copies[owner]++
						k := line{owner, m.Chat.Id, m.SenderId, m.SenderDeviceId}
						lines[k] = append(lines[k], placed{e.Seq, m.MessageId, m.PrevId, owner})
					}
				}
			}
			for _, kind := range []userlog.Kind{userlog.KindTask, kindPlainTask} {
				for _, r := range u.rows[kind] {
					task, err := decode[*chatv1.TaskRow](kind, r.body, nil)
					if err != nil {
						t.Fatal(err)
					}
					if m := task.GetCopy().GetMessage(); m != nil {
						w := of(m.MessageId)
						w.pending, w.sender = true, m.SenderId
						w.rows = append(w.rows, fmt.Sprintf("%s %s target %v", owner[:8], kind, task.GetCopy().GetTarget()))
						if r.content != nil {
							ofText[r.content] = m.MessageId
						}
					}
				}
			}
		}
		// Every text must be where its row says, and be the one that was written.
		if os.Getenv("VERIFY_TEXTS") == "no" {
			clear(ofText)
		}
		r := New(b, Options{Namespace: namespace, Name: shard})
		for part := range slices.Chunk(slices.Collect(maps.Keys(ofText)), 1000) {
			rows := make([]*found, len(part))
			for i, x := range part {
				rows[i] = &found{row: &row{content: &content{key: x.key, size: x.size, at: x.at, saved: true}}}
			}
			if err := r.fetch(t.Context(), rows); err != nil {
				t.Fatalf("texts of %s: %v", shard, err)
			}
			for i, x := range part {
				texts++
				if keyOf(ofText[x], rows[i].data) != x.key {
					damaged++
				}
			}
		}
		r.Close()
	}

	type tally struct{ confirmed, lostAtSender, copiesDue, copiesThere, copiesPending, copiesLost, open, savedWithoutAnswer, neverSaved int }
	by := map[string]*tally{}
	for id, a := range answers {
		n := by[a.load]
		if n == nil {
			n = &tally{}
			by[a.load] = n
		}
		w := seen[id]
		if a.result != "saved" && a.result != "duplicate" {
			if w == nil {
				n.neverSaved++
			} else {
				n.savedWithoutAnswer++
			}
			continue
		}
		n.confirmed++
		// A message to one person is saved first in the log of that one, with a task for the
		// sender's own copy. A message to a group is saved first in the log of the sender.
		if w == nil || w.own == 0 && (w.group || len(w.copies) == 0) {
			n.lostAtSender++
			t.Logf("NOT THERE %s", id)
			continue
		}
		if w.own == 0 {
			n.copiesDue += 2
			n.copiesThere++
			if w.pending {
				n.copiesPending++
				n.open++
			} else {
				n.copiesLost++
				t.Logf("NO COPY FOR THE SENDER %s %v", id, w.rows)
			}
			continue
		}
		others := []string{w.chat}
		if w.group {
			others = slices.DeleteFunc(slices.Collect(maps.Keys(members[w.chat])), func(m string) bool { return m == w.sender })
		}
		open := false
		for _, o := range others {
			n.copiesDue++
			switch {
			case w.copies[o] > 0:
				n.copiesThere++
			case w.pending:
				n.copiesPending++
				open = true
			default:
				n.copiesLost++
			}
		}
		if open {
			n.open++
		}
	}
	lost := damaged
	for _, load := range slices.Sorted(maps.Keys(by)) {
		n := by[load]
		lost += n.lostAtSender + n.copiesLost
		t.Logf("LOAD %-12s confirmed %d, lost at the sender %d | copies due %d, there %d, still to hand out %d (task saved, %d messages), lost %d | no answer: %d saved, %d not saved",
			load, n.confirmed, n.lostAtSender, n.copiesDue, n.copiesThere, n.copiesPending, n.open, n.copiesLost, n.savedWithoutAnswer, n.neverSaved)
	}
	for owner, list := range gaps {
		t.Logf("BURNT %s %s", owner, list)
	}
	repeats := 0
	for id, w := range seen {
		before := repeats
		if w.own > 1 {
			repeats++
		}
		for _, n := range w.copies {
			if n > 1 {
				repeats++
			}
		}
		if repeats > before {
			t.Logf("TWICE %s %+v pending %v %v", id, answers[id], w.pending, w.rows)
		}
	}
	wrong, holes := 0, 0
	for _, l := range lines {
		slices.SortFunc(l, func(a, b placed) int { return int(a.seq - b.seq) })
		for i := 1; i < len(l); i++ {
			if l[i].id < l[i-1].id { // ids of version 7, made in the order of sending
				wrong++
			}
			if l[i].prev != "" && l[i].prev != l[i-1].id {
				holes++
				p := seen[l[i].prev]
				if p == nil {
					p = &where{}
				}
				t.Logf("HOLE before %s %+v at %s seq %d: %s %+v pending %v %v", l[i].id, answers[l[i].id], l[i].owner[:8], l[i].seq, l[i].prev, answers[l[i].prev], p.pending, p.rows)
			}
		}
	}
	t.Logf("TEXTS %d read and compared, %d damaged. REPEATS %d. ORDER: %d lines, %d wrong, %d with a hole before a message", texts, damaged, repeats, len(lines), wrong, holes)
	if lost+repeats+wrong+holes > 0 {
		t.Errorf("FAILED: %d lost, %d repeated, %d out of order, %d holes", lost, repeats, wrong, holes)
	}
}

type answer struct{ load, result string }

func readAnswers(t *testing.T, path string) map[string]answer {
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	z, err := gzip.NewReader(f)
	if err != nil {
		t.Fatal(err)
	}
	text, err := io.ReadAll(z)
	if err != nil && !errors.Is(err, io.ErrUnexpectedEOF) { // the test was stopped
		t.Fatal(err)
	}
	text = text[:strings.LastIndexByte(string(text), '\n')+1]
	rows, err := encoded.NewReader(strings.NewReader(string(text))).ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]answer{}
	for _, r := range rows[1:] {
		out[r[2]] = answer{r[1], r[7]}
	}
	return out
}
