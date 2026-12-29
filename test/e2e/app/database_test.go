package app

import (
	"encoding/json"
	"fmt"
	"slices"
	"testing"
	"time"
)

func message(seq int64, id, prev string, c Content) Entry {
	m := &LogMessage{MessageID: id, Chat: Direct("alice"), SenderID: "alice", SenderDeviceID: "phone", SavedAtMS: seq * 10, Content: &c}
	if prev != "" {
		m.PrevID = &prev
	}
	return Entry{Seq: seq, EntryID: id, Message: m}
}

func shown(db *Database) []string {
	names := []string{}
	for _, m := range db.Timeline(Direct("alice")) {
		names = append(names, m.ID)
	}
	return names
}

func wantShown(t *testing.T, db *Database, want ...string) {
	t.Helper()
	if got := shown(db); !slices.Equal(got, want) {
		t.Fatalf("the app shows %v, want %v", got, want)
	}
}

func TestRepeatedEntriesAreIgnored(t *testing.T) {
	db := NewDatabase("bob")
	db.Save([]Entry{message(1, "a", "", Say("a")), message(4, "b", "a", Say("b"))}, start)
	db.Save([]Entry{message(1, "a", "", Say("a")), message(4, "b", "a", Say("b"))}, start)
	wantShown(t, db, "a", "b")
	if db.repeated != 2 || db.savedSeq != 4 || len(db.complaints) != 0 {
		t.Errorf("repeated %d, saved %d, complaints %v", db.repeated, db.savedSeq, db.complaints)
	}
}

func TestMistakesOfTheServerAreComplaints(t *testing.T) {
	tests := map[string][][]Entry{
		"one entry with two numbers":   {{message(1, "a", "", Say("a"))}, {message(2, "a", "", Say("a"))}},
		"a new entry below the cursor": {{message(5, "a", "", Say("a"))}, {message(3, "b", "", Say("b"))}},
		"no order in a batch":          {{message(2, "a", "", Say("a")), message(1, "b", "", Say("b"))}},
		"one message in two entries": {{message(1, "a", "", Say("a"))}, {func() Entry {
			e := message(2, "a", "", Say("a"))
			e.EntryID = "other"
			return e
		}()}},
	}
	for name, batches := range tests {
		t.Run(name, func(t *testing.T) {
			db := NewDatabase("bob")
			for _, b := range batches {
				db.Save(b, start)
			}
			if len(db.complaints) != 1 {
				t.Errorf("complaints: %v", db.complaints)
			}
		})
	}
}

func TestMessageWaitsForTheOneBeforeIt(t *testing.T) {
	db := NewDatabase("bob")
	db.Save([]Entry{message(3, "c", "b", Say("c")), message(4, "b", "a", Say("b"))}, start)
	wantShown(t, db)
	db.Save([]Entry{message(5, "a", "", Say("a"))}, start)
	wantShown(t, db, "c", "b", "a") // by the time of saving
	db.Save([]Entry{message(6, "e", "d", Say("e"))}, start)
	db.Release(start.Add(holdFor - time.Millisecond))
	wantShown(t, db, "c", "b", "a")
	db.Release(start.Add(holdFor))
	wantShown(t, db, "c", "b", "a", "e")
}

// The order in which changes arrive makes no difference.
func TestChangesInAnyOrder(t *testing.T) {
	entries := []Entry{
		message(1, "a", "", Say("old")),
		message(2, "edit1", "", Content{Edit: &Edit{TargetID: "a", Text: "one"}}),
		message(3, "edit2", "", Content{Edit: &Edit{TargetID: "a", Text: "two"}}),
		message(4, "like", "", Content{Reaction: &Reaction{TargetID: "a", Emoji: "x"}}),
		message(5, "unlike", "", Content{Reaction: &Reaction{TargetID: "a"}}),
	}
	remove := message(6, "delete", "", Content{Delete: &Delete{TargetID: "a"}})
	var try func(done, rest []Entry)
	try = func(done, rest []Entry) {
		if len(rest) > 0 {
			for i := range rest {
				try(append(slices.Clone(done), rest[i]), slices.Delete(slices.Clone(rest), i, i+1))
			}
			return
		}
		name := ""
		db := NewDatabase("bob")
		for i := range done {
			name += done[i].EntryID + " "
			e := done[i]
			e.Seq = int64(i + 1)
			db.Save([]Entry{e}, start)
		}
		m := db.messages["a"]
		deleted := slices.ContainsFunc(done, func(e Entry) bool { return e.EntryID == "delete" })
		if deleted != m.Deleted || !deleted && m.Content.Text.Text != "two" || deleted && m.Content.Text != nil || len(m.Reactions) != 0 {
			t.Errorf("%s: %s", name, fmt.Sprintf("%+v", *m))
		}
	}
	try(nil, entries)
	try(nil, append(slices.Clone(entries[:3]), remove))
}

// After some crashes Chat saves an entry of ticks without any tick in it.
func TestTicksWithoutATickAreConfirmed(t *testing.T) {
	db := NewDatabase("bob")
	var batch struct {
		Entries []Entry `json:"entries"`
	}
	text := `{"entries":[{"seq":7,"entry_id":"e7","receipts":[]}]}`
	if err := json.Unmarshal([]byte(text), &batch); err != nil {
		t.Fatal(err)
	}
	for range 2 { // the second time as after a lost ack
		db.Save(batch.Entries, start)
	}
	if db.savedSeq != 7 || len(db.complaints) != 0 || len(db.ticks) != 0 {
		t.Errorf("saved up to %d, complaints %q, ticks %v", db.savedSeq, db.complaints, db.ticks)
	}
}
