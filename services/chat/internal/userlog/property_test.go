package userlog_test

import (
	"context"
	"errors"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	userv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/user/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/storetest"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
)

// After any requests, the state in memory, the copy of a slave and a state that
// is loaded from the store are the same.
func TestApplyEqualsLoad(t *testing.T) {
	t.Parallel()
	for seed := range uint64(40) {
		rnd := rand.New(rand.NewPCG(seed, 1))
		now := time.UnixMilli(1_800_000_000_000)
		store := storetest.NewMemory(func() time.Time { return now })
		owner := userlog.UserID(uuid.New())
		limits := userlog.Limits{MaxTasks: 60, PushWait: 5 * time.Second}
		load := func() *userlog.State {
			st, err := store.Claim(context.Background(), owner, 1)
			if err != nil {
				t.Fatal(err)
			}
			l, err := store.Load(context.Background(), owner)
			if err != nil {
				t.Fatal(err)
			}
			return userlog.NewState(owner, limits, st, l, now)
		}
		s := load()
		copied := applyUpdate(t, nil, s.Snapshot(now), owner, limits, now)

		sender, senderDevice := uuid.NewString(), uuid.NewString()
		group := userlog.Group(uuid.NewString())
		devices := []string{uuid.NewString(), uuid.NewString(), uuid.NewString()}
		var sent []string
		last := ""
		content := func() *chatv1.Content {
			target := uuid.NewString()
			if len(sent) > 0 {
				target = sent[rnd.IntN(len(sent))]
			}
			switch rnd.IntN(5) {
			case 0:
				return &chatv1.Content{Kind: &chatv1.Content_Edit{Edit: &chatv1.Edit{TargetId: target, Text: "e"}}}
			case 1:
				return &chatv1.Content{Kind: &chatv1.Content_Delete{Delete: &chatv1.Delete{TargetId: target}}}
			case 2:
				return &chatv1.Content{Kind: &chatv1.Content_Reaction{Reaction: &chatv1.Reaction{TargetId: target}}}
			}
			return &chatv1.Content{Kind: &chatv1.Content_Text{Text: &chatv1.Text{Text: "t"}}}
		}
		request := func(b *userlog.Batch) error {
			device := devices[rnd.IntN(len(devices))]
			switch rnd.IntN(12) {
			case 0:
				_ = s.PlanRegister(b, device, commonv1.DeviceKind(1+rnd.IntN(2)), "")
			case 1:
				if rnd.IntN(4) == 0 {
					return s.PlanUserEvent(b, &userv1.UserEvent{Meta: &commonv1.EventMeta{EventId: uuid.NewString()},
						Change: &userv1.UserEvent_DeviceRemoved{DeviceRemoved: &userv1.DeviceRemoved{DeviceId: device}}}, nil)
				}
			case 2, 3:
				id, _ := userlog.ParseID[userlog.DeviceID](device)
				s.PlanAcks(b, userlog.Acks{id: rnd.Int64N(s.LogSeq + 3)}, nil)
			case 4:
				done := map[string]bool{}
				for _, task := range s.Tasks() {
					if rnd.IntN(2) == 0 {
						done[task.Key] = true
					}
				}
				s.PlanDone(b, done)
			case 5:
				id := uuid.NewString()
				return s.PlanAppend(b, &chatv1.LogEntry{EntryId: id, Body: &chatv1.LogEntry_Message{Message: &chatv1.Message{
					MessageId: id, Chat: group, SenderId: sender, SenderDeviceId: senderDevice, SavedAtMs: 1, Content: content()}}}, nil)
			case 6:
				return s.PlanRead(b, userlog.Read{Device: device, Chat: userlog.Direct(sender),
					UpTo: []*chatv1.ReadUpTo{{SenderId: sender, UpTo: &commonv1.Position{SavedAtMs: now.UnixMilli(), MessageId: "x"}}}})
			default:
				id := uuid.NewString()
				if len(sent) > 0 && rnd.IntN(4) == 0 {
					id = sent[rnd.IntN(len(sent))]
				}
				resp, err := s.PlanSend(b, userlog.Send{Chat: userlog.Direct(sender), Hidden: rnd.IntN(5) == 0,
					SendRequest: &chatv1.SendRequest{Sender: &chatv1.Sender{UserId: sender, DeviceId: senderDevice},
						MessageId: id, PrevId: last, Content: content()}})
				if err != nil {
					return err
				}
				if resp.Result == chatv1.SendResult_SEND_RESULT_SAVED {
					sent, last = append(sent, id), id
				}
			}
			return nil
		}

		for range 150 {
			now = now.Add(time.Duration(rnd.IntN(120)) * time.Second)
			b := s.NewBatch(now)
			for range 1 + rnd.IntN(4) {
				for {
					err := request(b)
					var need *userlog.NeedError
					if errors.As(err, &need) {
						row, err := store.Row(context.Background(), owner, need.Key)
						if err != nil {
							t.Fatal(err)
						}
						s.Remember(need.Key, row)
						continue
					}
					if err != nil && !errors.Is(err, userlog.ErrBusy) {
						t.Fatal(err)
					}
					break
				}
			}
			b.Seal()
			if b.Empty() {
				continue
			}
			if err := store.Write(context.Background(), owner, 1, b); err != nil {
				t.Fatalf("seed %d: %v", seed, err)
			}
			s.Apply(b)
			copied = applyUpdate(t, copied, b, owner, limits, now)
			loaded := load()
			same(t, seed, "loaded", s, loaded, now)
			same(t, seed, "slave's", s, copied, now)
		}
	}
}

func applyUpdate(t *testing.T, old *userlog.State, b *userlog.Batch, owner userlog.UserID, limits userlog.Limits, now time.Time) *userlog.State {
	t.Helper()
	u, err := b.CacheUpdate(owner)
	if err != nil {
		t.Fatal(err)
	}
	s, err := userlog.ApplyUpdate(old, owner, limits, u, now)
	if err != nil || s == nil {
		t.Fatalf("update: %v, %v", s, err)
	}
	return s
}

func same(t *testing.T, seed uint64, name string, want, got *userlog.State, now time.Time) {
	t.Helper()
	ws, gs := want.Static, got.Static
	gs.DevicesCheckedAtMs, gs.OwnerEpoch, ws.OwnerEpoch = ws.DevicesCheckedAtMs, 0, 0
	if ws != gs {
		t.Fatalf("seed %d: %s static columns %+v, want %+v", seed, name, gs, ws)
	}
	rows := func(s *userlog.State) (list []userlog.Row) {
		for _, r := range s.Snapshot(now).Puts {
			if r.Kind != userlog.KindID && r.Kind != userlog.KindLast { // only partly in memory
				list = append(list, r)
			}
		}
		return list
	}
	w, g := rows(want), rows(got)
	if len(w) != len(g) {
		t.Fatalf("seed %d: %s state has %d rows, want %d", seed, name, len(g), len(w))
	}
	for i := range w {
		if w[i].RowKey != g[i].RowKey || !proto.Equal(w[i].Body, g[i].Body) {
			t.Fatalf("seed %d: %s row %v: %v, want %v", seed, name, g[i].RowKey, g[i].Body, w[i].Body)
		}
	}
}
