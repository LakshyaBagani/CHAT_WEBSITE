package userlog

import (
	"fmt"
	"time"

	"google.golang.org/protobuf/proto"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
)

// CacheUpdate encodes a saved batch for the slaves.
func (b *Batch) CacheUpdate(owner UserID) (*chatv1.CacheUpdate, error) {
	u := &chatv1.CacheUpdate{
		UserId: owner.String(), FromRev: b.FromRev, ToRev: b.ToRev, DeleteMessagesUpTo: b.DeleteMessagesUpTo,
		Static: &chatv1.LogStatic{
			OwnerEpoch: b.Static.OwnerEpoch, LogSeq: b.Static.LogSeq, LastSavedAtMs: b.Static.LastSavedAtMs,
			DeliveredSeq: b.Static.DeliveredSeq, Deleted: b.Static.Deleted,
		},
	}
	for _, r := range b.Puts {
		body, err := proto.Marshal(r.Body)
		if err != nil {
			return nil, fmt.Errorf("encode row %s: %w", r.Kind, err)
		}
		u.Puts = append(u.Puts, &chatv1.LogRow{Key: &chatv1.LogRowKey{Kind: string(r.Kind), SortKey: r.Sort}, Body: body})
	}
	for _, key := range b.Deletes {
		u.Deletes = append(u.Deletes, &chatv1.LogRowKey{Kind: string(key.Kind), SortKey: key.Sort})
	}
	return u, nil
}

// ApplyUpdate brings a slave's copy up to date and returns it. An update from
// revision 0 is the whole state. It returns nil if old, which can be nil, is not
// the state that the update is based on.
//
// The time of the last device check is not in the update: a new master reads the
// static columns from the database anyway.
func ApplyUpdate(old *State, owner UserID, limits Limits, u *chatv1.CacheUpdate, now time.Time) (*State, error) {
	if u.FromRev == 0 {
		old = NewState(owner, limits, Static{}, Loaded{}, now)
	}
	if old == nil || old.Rev != u.FromRev {
		return nil, nil
	}
	st := u.Static
	b := &Batch{FromRev: u.FromRev, ToRev: u.ToRev, At: now, DeleteMessagesUpTo: u.DeleteMessagesUpTo, lastSeq: st.GetLogSeq(), Static: Static{
		OwnerEpoch: st.GetOwnerEpoch(), Rev: u.ToRev, LogSeq: st.GetLogSeq(), LastSavedAtMs: st.GetLastSavedAtMs(),
		DeliveredSeq: st.GetDeliveredSeq(), Deleted: st.GetDeleted(),
	}}
	for _, r := range u.Puts {
		body, err := NewBody(Kind(r.Key.GetKind()))
		if err != nil {
			return nil, err
		}
		if err := proto.Unmarshal(r.Body, body); err != nil {
			return nil, fmt.Errorf("decode row %s: %w", r.Key.GetKind(), err)
		}
		b.Puts = append(b.Puts, Row{RowKey: RowKey{Kind(r.Key.GetKind()), r.Key.GetSortKey()}, Body: body})
	}
	for _, key := range u.Deletes {
		b.Deletes = append(b.Deletes, RowKey{Kind(key.GetKind()), key.GetSortKey()})
	}
	old.Apply(b)
	if u.FromRev == 0 {
		// Here the number only says what is missing in memory.
		old.deletedTo, _ = lowestCursor(old.devices)
	}
	return old, nil
}
