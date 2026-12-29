package userlog

import (
	"slices"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
)

func TestJudge(t *testing.T) {
	old := func(seq int64) *chatv1.LogEntry { return &chatv1.LogEntry{Seq: seq} }
	after := func(prev, seq int64) *chatv1.LogEntry { return &chatv1.LogEntry{Seq: seq, PrevSeq: proto.Int64(prev)} }
	type rows = []*chatv1.LogEntry
	for _, tt := range []struct {
		name string
		rows rows
		real []int64
		gaps []Gap
	}{
		{"no rows", nil, nil, nil},
		{"the first entry of a log", rows{after(0, 1)}, []int64{1}, nil},
		{"without a gap", rows{after(0, 1), after(1, 2), after(2, 3)}, []int64{1, 2, 3}, nil},
		{"one stray", rows{after(0, 1), after(1, 2), after(1, 3)}, []int64{1, 3}, []Gap{{1, 3}}},
		{"numbers without a row", rows{after(0, 1), after(1, 9)}, []int64{1, 9}, []Gap{{1, 9}}},
		{"a stray before the first entry", rows{after(0, 1), after(0, 2)}, []int64{2}, []Gap{{0, 2}}},

		// Nobody knows of a later entry, so the highest is adopted. What it does not
		// name stays a stray.
		{"a stray at the top", rows{after(0, 1), after(1, 2)}, []int64{1, 2}, nil},
		{"several rows of a failed write at the top", rows{after(0, 1), after(1, 2), after(2, 3), after(3, 4)}, []int64{1, 2, 3, 4}, nil},
		{"two failed writes at the top", rows{after(0, 3), after(3, 4), after(4, 5), after(3, 6), after(6, 7)},
			[]int64{3, 6, 7}, []Gap{{0, 3}, {3, 6}}},

		{"two failed writes one after the other", rows{after(0, 3), after(3, 4), after(4, 5), after(3, 6), after(6, 7), after(3, 8)},
			[]int64{3, 8}, []Gap{{0, 3}, {3, 8}}},
		{"failed writes between real ones", rows{after(0, 1), after(1, 2), after(1, 3), after(3, 4), after(3, 5)},
			[]int64{1, 3, 5}, []Gap{{1, 3}, {3, 5}}},
		{"a stray that names a stray", rows{after(0, 1), after(1, 4), after(4, 6), after(1, 8)}, []int64{1, 8}, []Gap{{1, 8}}},

		{"the named row is missing", rows{after(0, 1), after(1, 2), after(3, 5)}, []int64{1, 2, 5}, []Gap{{3, 5}}},
		{"the named row is missing, with a stray", rows{after(0, 1), after(1, 2), after(3, 4), after(3, 5)},
			[]int64{1, 2, 5}, []Gap{{3, 5}}},
		{"all named rows are missing", rows{after(6, 8)}, []int64{8}, []Gap{{6, 8}}},

		{"from before the journal", rows{old(2), old(5), old(9)}, []int64{2, 5, 9}, nil},
		{"the journal begins", rows{old(2), old(5), after(5, 1001), after(1001, 1002)}, []int64{2, 5, 1001, 1002}, []Gap{{5, 1001}}},
		{"the journal begins with a stray", rows{old(2), old(5), after(5, 6), after(5, 7)}, []int64{2, 5, 7}, []Gap{{5, 7}}},
		{"it begins after a row that is missing", rows{old(2), old(5), after(7, 9)}, []int64{2, 5, 9}, []Gap{{7, 9}}},
	} {
		real, gaps := Judge(tt.rows)
		var seqs []int64
		for _, e := range real {
			seqs = append(seqs, e.Seq)
		}
		if !slices.Equal(seqs, tt.real) || !slices.Equal(gaps, tt.gaps) {
			t.Errorf("%s: real %v, gaps %v; want %v, %v", tt.name, seqs, gaps, tt.real, tt.gaps)
		}
	}
}

// The rows of the two tables look alike to Judge. It must not matter which of
// them are heavy: a stray is always a plain one, but it can stand between two
// heavy ones, and name one.
func TestJudgeBothTables(t *testing.T) {
	heavy := []*chatv1.LogEntry{message(1, 0), message(5, 3), message(9, 5)}
	plain := []*chatv1.LogEntry{ticksAfter(1, 3), ticksAfter(3, 4), ticksAfter(5, 6), ticksAfter(5, 7), ticksAfter(9, 10)}
	rows := slices.Concat(heavy, plain)
	slices.SortFunc(rows, func(a, b *chatv1.LogEntry) int { return int(a.Seq - b.Seq) })
	real, gaps := Judge(rows)
	want := []*chatv1.LogEntry{heavy[0], plain[0], heavy[1], heavy[2], plain[4]}
	if !slices.Equal(real, want) {
		t.Errorf("real %v", real)
	}
	if want := []Gap{{1, 3}, {3, 5}, {5, 9}}; !slices.Equal(gaps, want) {
		t.Errorf("gaps %v, want %v", gaps, want)
	}
}

func message(seq, prev int64) *chatv1.LogEntry {
	return &chatv1.LogEntry{Seq: seq, PrevSeq: proto.Int64(prev), Body: &chatv1.LogEntry_Message{Message: &chatv1.Message{SavedAtMs: seq}}}
}

func ticksAfter(prev, seq int64) *chatv1.LogEntry {
	return &chatv1.LogEntry{Seq: seq, PrevSeq: proto.Int64(prev), Body: &chatv1.LogEntry_Receipts{Receipts: &chatv1.Receipts{}}}
}

func TestEntryTTL(t *testing.T) {
	const day = 24 * time.Hour
	now := time.UnixMilli(1_800_000_000_500)
	copied := func(age time.Duration) *chatv1.LogEntry { return message(now.Add(-age).UnixMilli(), 0) }
	for _, tt := range []struct {
		name string
		e    *chatv1.LogEntry
		want time.Duration
	}{
		{"ticks", ticksAfter(0, 1), 30 * day},
		{"a new message", copied(0), 30 * day},
		{"a clock that is ahead", copied(-time.Hour), 30 * day},
		{"a message of last week", copied(7 * day), 23 * day},
		{"whole seconds", copied(day + 300*time.Millisecond), 29*day - time.Second},
		{"less than a second", copied(30*day - 900*time.Millisecond), 0},
		{"too old", copied(31 * day), -day},
		{"a message without a time", message(0, 0), 30 * day},
	} {
		if got := EntryTTL(tt.e, now); got != tt.want {
			t.Errorf("%s: %v, want %v", tt.name, got, tt.want)
		}
	}
}

func TestPlainWriteEmpty(t *testing.T) {
	if !(PlainWrite{}).Empty() {
		t.Error("nothing is not empty")
	}
	for name, w := range map[string]PlainWrite{
		"entries":          {Entries: []*chatv1.LogEntry{message(1, 0)}},
		"tasks":            {Tasks: []PlainTask{{Key: "k"}}},
		"ids":              {IDs: []IDRow{{ID: "a"}}},
		"finished":         {Finished: map[Work]int64{WorkIDs: 1}},
		"confirmed":        {Confirmed: map[string]int64{"d": 1}},
		"burnt":            {Burnt: []Gap{{1, 3}}},
		"delete entries":   {DeleteEntriesTo: 1},
		"delete tasks":     {DeleteTasksTo: "k"},
		"delete messages":  {DeleteMessagesTo: 1},
		"delete log tasks": {DeleteLogTasksTo: "k"},
	} {
		if w.Empty() {
			t.Errorf("%s: empty", name)
		}
	}
}
