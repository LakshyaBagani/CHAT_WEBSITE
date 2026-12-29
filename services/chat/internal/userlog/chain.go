package userlog

import (
	"slices"
	"time"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
)

// Gap is the range of seqs between two others, which are not part of it. Between
// an entry and the one that it names, no seq has an entry that counts.
type Gap struct{ After, Before int64 }

// Judge finds out which rows are real. With the journal, a plain write that
// seemed to fail can have left rows, or leave them later. Nobody was told about
// them, and their content comes again under other seqs, so they must not count.
// Each entry names the real one before it, so a row between the two is such a
// leftover. The highest row is real: nobody was told anything else about it.
//
// rows are in order, from both tables, and nothing is missing above the first
// one. gaps are all ranges of seqs that the real entries skip, also without a
// row: one can still arrive.
func Judge(rows []*chatv1.LogEntry) (real []*chatv1.LogEntry, gaps []Gap) {
	for i := len(rows) - 1; i >= 0; {
		e := rows[i]
		real = append(real, e)
		i--
		if e.PrevSeq == nil {
			continue // from before the journal, and so is the next one
		}
		prev := e.GetPrevSeq()
		if prev < e.Seq-1 {
			gaps = append(gaps, Gap{After: prev, Before: e.Seq})
		}
		// If the named row has expired or was deleted, the next one below it is real.
		for i >= 0 && rows[i].Seq > prev {
			i--
		}
	}
	slices.Reverse(real)
	slices.Reverse(gaps)
	return real, gaps
}

// MustLoad reports whether a load must read a row of user_entries, however many it
// has already. finishedIDs is the saved number of WorkIDs, or 0. There can be rows
// of failed writes above it. Without that number all rows of the journal are
// needed; the ones from before it, which have no prev_seq, all count.
func MustLoad(e *chatv1.LogEntry, finishedIDs int64) bool {
	return e.Seq > finishedIDs && (finishedIDs > 0 || e.PrevSeq != nil)
}

// EntryTTL is how long an entry lives in the table user_entries. A message that
// comes late has only what is left since it was sent. 0 or less: it is not saved
// at all.
func EntryTTL(e *chatv1.LogEntry, now time.Time) time.Duration {
	ttl := messageTTL
	if ms := e.GetMessage().GetSavedAtMs(); ms > 0 {
		ttl = min(ttl, time.UnixMilli(ms).Add(messageTTL).Sub(now))
	}
	return ttl.Truncate(time.Second) // Cassandra takes whole seconds, and 0 means for ever
}
