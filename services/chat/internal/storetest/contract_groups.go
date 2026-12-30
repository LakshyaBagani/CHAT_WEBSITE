package storetest

import (
	"context"
	"maps"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/actor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
)

// GroupStore is what the logs of groups are kept in.
type GroupStore interface {
	actor.PlainStore
	actor.GroupRows
}

// RunGroups checks a store for the logs of groups, and what the members save about them.
func RunGroups(t *testing.T, logs actor.LogStore, groups GroupStore, users Store, hints actor.HintReader) {
	message := func(seq, prev int64) *chatv1.LogEntry {
		id := uuid.NewString()
		return &chatv1.LogEntry{EntryId: id, Seq: seq, PrevSeq: proto.Int64(prev), GroupVersion: 7, Body: &chatv1.LogEntry_Message{Message: &chatv1.Message{
			MessageId: id, SenderId: uuid.NewString(), SavedAtMs: time.Now().UnixMilli(),
			Content: &chatv1.Content{Kind: &chatv1.Content_Text{Text: &chatv1.Text{Text: "hello"}}}}}}
	}
	seqs := func(rows []userlog.GroupRow) (list []int64) {
		for _, r := range rows {
			list = append(list, r.Entry.Seq)
		}
		return list
	}

	t.Run("pages of a group", func(t *testing.T) {
		ctx, group := t.Context(), userlog.UserID(uuid.New())
		if rows, more, err := groups.MessagesAfter(ctx, group.String(), 0, 5); err != nil || len(rows) > 0 || more {
			t.Fatalf("a group that nobody has written to: %d rows, more %t, %v", len(rows), more, err)
		}
		if _, err := logs.Claim(ctx, group, 1, actor.ClaimOptions{Reserve: 9_000}); err != nil {
			t.Fatal(err)
		}
		all := []int64{3, 4, 4_095, 4_096, 8_200} // in three partitions
		w, prev := userlog.PlainWrite{}, int64(0)
		for _, seq := range all {
			w.Entries, prev = append(w.Entries, message(seq, prev)), seq
		}
		began := time.Now()
		if err := groups.WritePlain(ctx, group, w); err != nil {
			t.Fatal(err)
		}
		for _, tt := range []struct {
			after int64
			limit int
			want  []int64
			more  bool
		}{{0, 10, all, false}, {0, 2, all[:2], true}, {4, 2, all[2:4], true}, {4_095, 10, all[3:], false}, {8_200, 10, nil, false}} {
			rows, more, err := groups.MessagesAfter(ctx, group.String(), tt.after, tt.limit)
			if err != nil || !slices.Equal(seqs(rows), tt.want) || more != tt.more {
				t.Errorf("after %d, limit %d: %v, more %t, %v; want %v, %t", tt.after, tt.limit, seqs(rows), more, err, tt.want, tt.more)
			}
			for _, r := range rows {
				if r.Entry.GroupVersion != 7 || r.TTL < 29*24*time.Hour || r.WrittenAt.Sub(began).Abs() > time.Minute {
					t.Errorf("row %d: version %d, TTL %v, written %v", r.Entry.Seq, r.Entry.GroupVersion, r.TTL, r.WrittenAt)
				}
			}
		}
		for _, tt := range []struct {
			before int64
			limit  int
			want   []int64
		}{{0, 10, []int64{8_200, 4_096, 4_095, 4, 3}}, {0, 2, []int64{8_200, 4_096}}, {4_096, 2, []int64{4_095, 4}}, {3, 10, nil}} {
			rows, err := groups.MessagesBefore(ctx, group.String(), tt.before, tt.limit)
			if err != nil || !slices.Equal(seqs(rows), tt.want) {
				t.Errorf("before %d, limit %d: %v, %v; want %v", tt.before, tt.limit, seqs(rows), err, tt.want)
			}
		}
	})

	t.Run("numbers of a member", func(t *testing.T) {
		ctx, u := t.Context(), userlog.UserID(uuid.New())
		save := func(numbers map[string]int64) {
			t.Helper()
			if err := users.WritePlain(ctx, u, userlog.PlainWrite{Groups: numbers}); err != nil {
				t.Fatal(err)
			}
		}
		want := func(numbers map[string]int64) {
			t.Helper()
			rows, err := users.LoadPlain(ctx, u)
			if err != nil || !maps.Equal(rows.Groups, numbers) {
				t.Errorf("%v, %v; want %v", rows.Groups, err, numbers)
			}
		}
		save(map[string]int64{"start/g": 0, "told/g": 9})
		save(map[string]int64{"start/g": 0, "told/g": 5}) // a late write of an old master
		want(map[string]int64{"start/g": 0, "told/g": 9})
		if err := users.DropPlain(ctx, u); err != nil {
			t.Fatal(err)
		}
		save(map[string]int64{"told/g": 12}) // it comes too late
		want(map[string]int64{})
	})

	t.Run("the hint of one user", func(t *testing.T) {
		ctx, u := context.WithoutCancel(t.Context()), userlog.UserID(uuid.New())
		want := func(yes bool) {
			t.Helper()
			if found, err := hints.HasHint(ctx, u); err != nil || found != yes {
				t.Errorf("found %t, %v; want %t", found, err, yes)
			}
		}
		want(false)
		if err := users.PutHint(ctx, u, 3); err != nil {
			t.Fatal(err)
		}
		want(true)
		if err := users.DeleteHints(ctx, u, 3); err != nil {
			t.Fatal(err)
		}
		want(false)
	})
}
