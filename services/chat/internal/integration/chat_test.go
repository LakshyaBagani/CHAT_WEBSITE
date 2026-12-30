//go:build integration

package integration

import (
	"bytes"
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	groupv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/group/v1"
	notificationv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/notification/v1"
	userv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/user/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/shardroute"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/testkit"
)

const (
	soon = 15 * time.Second

	saved       = chatv1.SendResult_SEND_RESULT_SAVED
	duplicate   = chatv1.SendResult_SEND_RESULT_DUPLICATE
	prevMissing = chatv1.SendResult_SEND_RESULT_PREV_MISSING

	delivered = chatv1.ReceiptKind_RECEIPT_KIND_DELIVERED
	read      = chatv1.ReceiptKind_RECEIPT_KIND_READ
)

func TestChat(t *testing.T)                { testChat(t, installation{}) }
func TestChatWithPlainWrites(t *testing.T) { testChat(t, installation{settings: plainWrites}) }

// TestChatOnThreeNodes is what production has: three copies of everything, of
// which one can be missing.
func TestChatOnThreeNodes(t *testing.T) {
	testChat(t, installation{settings: plainWrites, copies: 3})
}

// With the journal there is one conditional write for each message, and none for
// its copies, ticks and reads.
func TestChatWithJournal(t *testing.T) { testChat(t, installation{settings: withJournal}) }

func TestJournalOnThreeNodes(t *testing.T) {
	testChat(t, installation{settings: withJournal, copies: 3})
}

// Groups have logs of their own, and their members have no copies.
func TestChatWithGroupLogs(t *testing.T) { testChat(t, installation{settings: withGroupLogs}) }

func TestGroupLogsOnThreeNodes(t *testing.T) {
	testChat(t, installation{settings: withGroupLogs, copies: 3})
}

func testChat(t *testing.T, in installation) {
	c := startCluster(t, in)
	// These disturb nobody.
	t.Run("calm", func(t *testing.T) {
		t.Run("direct messages", func(t *testing.T) { t.Parallel(); testDirect(t, c) })
		t.Run("refused requests", func(t *testing.T) { t.Parallel(); testRefused(t, c) })
		t.Run("offline delivery", func(t *testing.T) { t.Parallel(); testOffline(t, c) })
		t.Run("group messages", func(t *testing.T) { t.Parallel(); testGroup(t, c) })
		t.Run("removed member", func(t *testing.T) { t.Parallel(); testRemovedMember(t, c) })
		t.Run("group events", func(t *testing.T) { t.Parallel(); testGroupEvents(t, c) })
		t.Run("blocked sender", func(t *testing.T) { t.Parallel(); testBlocked(t, c) })
		t.Run("edit and delete at once", func(t *testing.T) { t.Parallel(); testEditDelete(t, c) })
		t.Run("read and delete chat", func(t *testing.T) { t.Parallel(); testRead(t, c) })
		t.Run("late attach", func(t *testing.T) { t.Parallel(); testLateAttach(t, c) })
		t.Run("removed device", func(t *testing.T) { t.Parallel(); testRemovedDevice(t, c) })
		t.Run("deleted account", func(t *testing.T) { t.Parallel(); testDeletedAccount(t, c) })
		t.Run("bad records", func(t *testing.T) { t.Parallel(); testBadRecords(t, c) })
	})
	// These do, so they run one after the other.
	t.Run("ticks of each device", func(t *testing.T) { testTicksOfEachDevice(t, c) })
	if c.journal() {
		t.Run("one conditional write for a message", func(t *testing.T) { testConditionalWrites(t, c) })
	}
	t.Run("large groups", func(t *testing.T) { testLargeGroups(t, c) })
	t.Run("cassandra down", func(t *testing.T) { testCassandraDown(t, c) })
	t.Run("kafka down", func(t *testing.T) { testKafkaDown(t, c) })
	t.Run("redis emptied", func(t *testing.T) { testRedisEmptied(t, c) })
	if c.copies > 1 {
		t.Run("one node away", func(t *testing.T) { testNodeAway(t, c) })
	}
	t.Run("paused master", func(t *testing.T) { testPausedMaster(t, c) })
	t.Run("killed masters", func(t *testing.T) { testKilledMasters(t, c) })
	t.Run("clean stop", func(t *testing.T) { testCleanStop(t, c) })
	t.Run("handover", func(t *testing.T) { testHandover(t, c) })
	t.Run("new shard", func(t *testing.T) { testNewShard(t, c) })
	if c.journal() {
		t.Run("a minute without Kafka", func(t *testing.T) { testMinuteWithoutKafka(t, c) })
		t.Run("ZooKeeper away", func(t *testing.T) { testZooKeeperAway(t, c) })
		t.Run("one server killed again and again", func(t *testing.T) { testKilledServer(t, c) })
		t.Run("nothing is left", func(t *testing.T) { testNothingIsLeft(t, c) })
	}

	all := c.logs()
	if strings.Contains(all, secret) {
		t.Error("the logs have the text of messages")
	}
	if i := strings.Index(all, "DATA RACE"); i >= 0 {
		t.Errorf("a data race in a server:\n%s", all[i:min(len(all), i+4000)])
	}
	if i := strings.Index(all, "panic"); i >= 0 {
		t.Errorf("a panic in a server:\n%s", all[max(0, i-200):min(len(all), i+3000)])
	}
}

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	testkit.Eventually(t, soon, what, ok)
}

func has(d *device, id string) bool {
	return d.find(func(e *chatv1.LogEntry) bool { return e.EntryId == id }) != nil
}

func testDirect(t *testing.T, c *cluster) {
	alice, bob := c.user(t), c.user(t)
	aliceWeb := c.device(t, alice.user, web)
	aliceWeb.connect()
	chat := direct(bob)
	one := alice.mustSend(chat, text())
	two := alice.mustSend(chat, text())

	// The same message from many goroutines at once.
	three := uuid.Must(uuid.NewV7()).String()
	var results [10]*chatv1.SendResponse
	var wg sync.WaitGroup
	for i := range results {
		wg.Go(func() {
			resp, err := alice.try(chat, three, two, text())
			if err != nil {
				t.Error(err)
				return
			}
			results[i] = resp
		})
	}
	wg.Wait()
	first := 0
	for _, r := range results {
		if r.GetResult() == saved {
			first++
		} else if r.GetResult() != duplicate {
			t.Errorf("result %v", r.GetResult())
		}
		if r.GetSavedAtMs() != results[0].GetSavedAtMs() {
			t.Error("the answers have different times")
		}
	}
	if first > 1 {
		t.Errorf("saved %d times", first)
	}
	if resp, err := alice.try(chat, uuid.Must(uuid.NewV7()).String(), one, text()); err != nil || resp.Result != prevMissing || resp.LastId != three {
		t.Errorf("a gap: %v, %v", resp, err)
	}

	want := []string{one, two, three}
	eventually(t, "the messages", func() bool { return slices.Equal(bob.messagesFrom(alice, alice.user), want) })
	eventually(t, "the copies on the website", func() bool { return slices.Equal(aliceWeb.messagesFrom(alice, bob.user), want) })
	eventually(t, "the second tick", func() bool { return alice.ticked(bob.user, bob.user, delivered) == three })
	testkit.Eventually(t, c.cleanUp(), "the messages to be deleted", func() bool {
		return c.rows(bob.user, "msg") == 0 && c.rows(alice.user, "msg") == 0 && c.left(bob.user).waiting() == 0
	})
	if n := c.rows(bob.user, "id"); n != 3 {
		t.Errorf("%d ids are kept, want 3", n)
	}
	for _, d := range []*device{alice, aliceWeb, bob} {
		if err := d.healthy(); err != nil {
			t.Error(err)
		}
	}
}

func testRefused(t *testing.T, c *cluster) {
	alice, bob := c.user(t), c.user(t)
	id := func() string { return uuid.Must(uuid.NewV7()).String() }
	for name, tt := range map[string]struct {
		id, prev string
		chat     *commonv1.ChatRef
		content  *chatv1.Content
		want     chatv1.SendResult
	}{
		"unknown user":  {id(), "", &commonv1.ChatRef{Kind: commonv1.ChatKind_CHAT_KIND_DIRECT, Id: uuid.NewString()}, text(), chatv1.SendResult_SEND_RESULT_UNKNOWN_CHAT},
		"unknown group": {id(), "", &commonv1.ChatRef{Kind: commonv1.ChatKind_CHAT_KIND_GROUP, Id: uuid.NewString()}, text(), chatv1.SendResult_SEND_RESULT_UNKNOWN_CHAT},
		"no content":    {id(), "", direct(bob), nil, chatv1.SendResult_SEND_RESULT_INVALID},
		"too long":      {id(), "", direct(bob), &chatv1.Content{Kind: &chatv1.Content_Text{Text: &chatv1.Text{Text: strings.Repeat("x", 5000)}}}, chatv1.SendResult_SEND_RESULT_INVALID},
		"bad id":        {uuid.NewString(), "", direct(bob), text(), chatv1.SendResult_SEND_RESULT_INVALID},
		"no target":     {id(), "", direct(bob), &chatv1.Content{Kind: &chatv1.Content_Edit{Edit: &chatv1.Edit{TargetId: id(), Text: "x"}}}, chatv1.SendResult_SEND_RESULT_TARGET_NOT_FOUND},
	} {
		if resp, err := alice.try(tt.chat, tt.id, tt.prev, tt.content); err != nil || resp.Result != tt.want {
			t.Errorf("%s: %v, %v", name, resp.GetResult(), err)
		}
	}
	_, err := call(c, alice.user, func(chat chatv1.ChatServiceClient, ctx context.Context) (*chatv1.AttachResponse, error) {
		return chat.Attach(ctx, &chatv1.AttachRequest{UserId: alice.user, DeviceId: uuid.NewString(), Route: &chatv1.Route{Server: "x", ConnId: uuid.NewString()}})
	})
	if status.Code(err) != codes.NotFound {
		t.Errorf("attach of an unknown device: %v", err)
	}
}

func testOffline(t *testing.T, c *cluster) {
	alice := c.user(t)
	bob := c.device(t, uuid.NewString(), phone) // never connected
	bobWeb := c.device(t, bob.user, web)
	bobWeb.connect()
	var want []string
	for range 5 {
		want = append(want, alice.mustSend(direct(bob), text()))
	}
	eventually(t, "the website", func() bool { return slices.Equal(bobWeb.messagesFrom(alice, alice.user), want) })
	eventually(t, "the tick of the first device", func() bool { return alice.ticked(bob.user, bob.user, delivered) == want[4] })
	if n := c.rows(bob.user, "msg"); n < 5 {
		t.Errorf("%d messages are left, but the phone has none of them", n)
	}
	bob.connect()
	eventually(t, "the phone", func() bool { return slices.Equal(bob.messagesFrom(alice, alice.user), want) })
	testkit.Eventually(t, c.cleanUp(), "the messages to be deleted", func() bool { return c.rows(bob.user, "msg") == 0 })

	// Away, and back again.
	bob.disconnect()
	want = append(want, alice.mustSend(direct(bob), text()))
	time.Sleep(500 * time.Millisecond)
	if has(bob, want[5]) {
		t.Error("the phone is offline, but got a message")
	}
	bob.connect()
	eventually(t, "the phone again", func() bool { return slices.Equal(bob.messagesFrom(alice, alice.user), want) })
}

// team makes a group. The first one is its admin.
func (c *cluster) team(t *testing.T, all ...*device) *commonv1.ChatRef {
	id := uuid.NewString()
	c.people.changeGroup(t, id, func(g *group) {
		for i, d := range all {
			g.roles[d.user] = groupv1.Role_ROLE_MEMBER
			if i == 0 {
				g.roles[d.user] = groupv1.Role_ROLE_ADMIN
			}
		}
	})
	return &commonv1.ChatRef{Kind: commonv1.ChatKind_CHAT_KIND_GROUP, Id: id}
}

func testGroup(t *testing.T, c *cluster) {
	all := []*device{c.user(t), c.user(t), c.user(t), c.user(t)}
	aliceWeb := c.device(t, all[0].user, web)
	aliceWeb.connect()
	chat := c.team(t, all...)
	want := map[*device][]string{}
	var wg sync.WaitGroup
	var mu sync.Mutex
	for _, d := range all {
		wg.Go(func() {
			for range 10 {
				id, result := d.send(chat, text())
				if result != saved {
					t.Errorf("result %v", result)
				}
				mu.Lock()
				want[d] = append(want[d], id)
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	for _, from := range all {
		for _, to := range append(slices.Clone(all), aliceWeb) {
			if to == from {
				continue
			}
			eventually(t, "the group's messages", func() bool { return len(to.messagesFrom(from, chat.Id)) >= 10 })
			if got := to.messagesFrom(from, chat.Id); !slices.Equal(got, want[from]) {
				t.Errorf("got %v, want %v", got, want[from])
			}
		}
		for _, reader := range all {
			if reader != from {
				eventually(t, "a tick", func() bool { return from.ticked(reader.user, chat.Id, delivered) == want[from][9] })
			}
		}
	}
	// An admin deletes the message of someone else, who cannot do the same.
	target := want[all[1]][9]
	remove := &chatv1.Content{Kind: &chatv1.Content_Delete{Delete: &chatv1.Delete{TargetId: target}}}
	if _, result := all[2].send(chat, remove); result != chatv1.SendResult_SEND_RESULT_NOT_ALLOWED {
		t.Errorf("a member deleted a message: %v", result)
	}
	id := all[0].mustSend(chat, remove)
	eventually(t, "the delete", func() bool { return has(all[3], id) })

	c.people.changeGroup(t, chat.Id, func(g *group) { g.adminsOnly = true })
	if _, result := all[2].send(chat, text()); result != chatv1.SendResult_SEND_RESULT_ADMINS_ONLY {
		t.Errorf("a member wrote: %v", result)
	}
	for _, d := range all {
		if err := d.healthy(); err != nil {
			t.Error(err)
		}
	}
}

func testRemovedMember(t *testing.T, c *cluster) {
	alice, bob, eve := c.user(t), c.user(t), c.user(t)
	chat := c.team(t, alice, bob, eve)
	before := alice.mustSend(chat, text())
	eventually(t, "the message before", func() bool { return has(eve, before) })
	for round := range 5 {
		c.people.changeGroup(t, chat.Id, func(g *group) { delete(g.roles, eve.user) }) // confirmed when it returns
		after := alice.mustSend(chat, text())
		eventually(t, "the message after", func() bool { return has(bob, after) })
		time.Sleep(200 * time.Millisecond)
		if has(eve, after) {
			t.Fatalf("round %d: someone who was removed got a message", round)
		}
		if _, result := eve.send(chat, text()); result != chatv1.SendResult_SEND_RESULT_NOT_MEMBER {
			t.Errorf("someone who was removed wrote: %v", result)
		}
		c.people.changeGroup(t, chat.Id, func(g *group) { g.roles[eve.user] = groupv1.Role_ROLE_MEMBER })
	}
}

// The last admin leaves: two events with the same version.
func testGroupEvents(t *testing.T, c *cluster) {
	alice, bob, carol := c.user(t), c.user(t), c.user(t)
	chat := c.team(t, alice, bob, carol)
	version := c.people.changeGroup(t, chat.Id, func(g *group) {
		delete(g.roles, alice.user)
		g.roles[bob.user] = groupv1.Role_ROLE_ADMIN
	})
	event := func(e *groupv1.GroupEvent) string {
		e.Meta, e.GroupId = &commonv1.EventMeta{EventId: uuid.NewString(), Version: version}, chat.Id
		c.publish(t, "group.events", chat.Id, e)
		c.publish(t, "group.events", chat.Id, e) // Kafka can repeat
		return e.Meta.EventId
	}
	left := event(&groupv1.GroupEvent{Change: &groupv1.GroupEvent_MembersRemoved{MembersRemoved: &groupv1.MembersRemoved{UserIds: []string{alice.user}, Left: true}}})
	role := event(&groupv1.GroupEvent{Change: &groupv1.GroupEvent_RoleChanged{RoleChanged: &groupv1.RoleChanged{UserId: bob.user, Role: groupv1.Role_ROLE_ADMIN}}})
	eventually(t, "both events", func() bool {
		return has(alice, left) && has(bob, left) && has(bob, role) && has(carol, left) && has(carol, role)
	})
	time.Sleep(300 * time.Millisecond)
	if has(alice, role) {
		t.Error("someone who left got the next event")
	}
	for _, d := range []*device{alice, bob, carol} {
		if err := d.healthy(); err != nil {
			t.Error(err)
		}
	}
}

func testBlocked(t *testing.T, c *cluster) {
	alice, bob := c.user(t), c.user(t)
	aliceWeb := c.device(t, alice.user, web)
	aliceWeb.connect()
	one := alice.mustSend(direct(bob), text())
	eventually(t, "the first message", func() bool { return has(bob, one) })
	c.people.changeUser(t, bob.user, func(p *person) { p.blocked[alice.user] = true })
	hidden := alice.mustSend(direct(bob), text()) // the sender sees nothing of it
	if _, result := bob.send(direct(alice), text()); result != chatv1.SendResult_SEND_RESULT_YOU_BLOCKED_USER {
		t.Errorf("a message to someone who is blocked: %v", result)
	}
	eventually(t, "the copy for the sender's website", func() bool { return has(aliceWeb, hidden) })
	c.people.changeUser(t, bob.user, func(p *person) { delete(p.blocked, alice.user) })
	three := alice.mustSend(direct(bob), text())
	eventually(t, "the message after the block", func() bool { return has(bob, three) })
	if has(bob, hidden) {
		t.Error("a message of a blocked person arrived")
	}
	if e := bob.find(func(e *chatv1.LogEntry) bool { return e.EntryId == three }); e.GetMessage().PrevId != "" {
		t.Error("the app would wait for the hidden message")
	}
}

func testEditDelete(t *testing.T, c *cluster) {
	alice, bob := c.user(t), c.user(t)
	aliceWeb := c.device(t, alice.user, web)
	aliceWeb.connect()
	for range 10 {
		target := alice.mustSend(direct(bob), text())
		var edit, remove string
		var wg sync.WaitGroup
		wg.Go(func() {
			edit, _ = alice.send(direct(bob), &chatv1.Content{Kind: &chatv1.Content_Edit{Edit: &chatv1.Edit{TargetId: target, Text: "new"}}})
		})
		wg.Go(func() {
			remove, _ = aliceWeb.send(direct(bob), &chatv1.Content{Kind: &chatv1.Content_Delete{Delete: &chatv1.Delete{TargetId: target}}})
		})
		wg.Wait()
		eventually(t, "both changes", func() bool { return has(bob, edit) && has(bob, remove) })
		d := bob.find(func(e *chatv1.LogEntry) bool { return e.EntryId == remove }).GetMessage().Content.GetDelete()
		if d.TargetId != target || d.TargetSenderId != alice.user || d.TargetSavedAtMs == 0 {
			t.Errorf("delete %v", d)
		}
	}
	if err := bob.healthy(); err != nil {
		t.Error(err)
	}
}

func testRead(t *testing.T, c *cluster) {
	alice, bob := c.user(t), c.user(t)
	bobWeb := c.device(t, bob.user, web)
	bobWeb.connect()
	id := alice.mustSend(direct(bob), text())
	eventually(t, "the message", func() bool { return has(bobWeb, id) && has(bob, id) })
	at := bobWeb.find(func(e *chatv1.LogEntry) bool { return e.EntryId == id }).GetMessage().SavedAtMs
	mark := func(sender string) error {
		_, err := call(c, bob.user, func(chat chatv1.ChatServiceClient, ctx context.Context) (*chatv1.MarkReadResponse, error) {
			return chat.MarkRead(ctx, &chatv1.MarkReadRequest{UserId: bob.user, DeviceId: bobWeb.id, Chat: direct(alice),
				Read: []*chatv1.ReadUpTo{{SenderId: sender, UpTo: &commonv1.Position{SavedAtMs: at, MessageId: id}}}})
		})
		return err
	}
	check(t, mark(alice.user))
	eventually(t, "the blue tick", func() bool { return alice.ticked(bob.user, bob.user, read) == id })
	eventually(t, "the other device", func() bool {
		return bob.find(func(e *chatv1.LogEntry) bool { return e.GetReadSync() != nil }) != nil
	})
	if err := mark(uuid.NewString()); status.Code(err) != codes.InvalidArgument {
		t.Errorf("a tick for a stranger: %v", err)
	}

	op := uuid.NewString()
	for range 2 {
		_, err := call(c, bob.user, func(chat chatv1.ChatServiceClient, ctx context.Context) (*chatv1.DeleteChatResponse, error) {
			return chat.DeleteChat(ctx, &chatv1.DeleteChatRequest{UserId: bob.user, DeviceId: bob.id, OpId: op, Chat: direct(alice), UpToMs: at})
		})
		check(t, err)
	}
	eventually(t, "the deleted chat", func() bool { return has(bobWeb, op) })
	if err := bobWeb.healthy(); err != nil {
		t.Error(err)
	}
}

// The calls of an old connection come after those of the new one.
func testLateAttach(t *testing.T, c *cluster) {
	alice, bob := c.user(t), c.user(t)
	first := alice.mustSend(direct(bob), text())
	eventually(t, "the first message", func() bool { return has(bob, first) })
	for range 5 {
		old := uuid.NewString()
		_, err := call(c, bob.user, func(chat chatv1.ChatServiceClient, ctx context.Context) (*chatv1.AttachResponse, error) {
			return chat.Attach(ctx, &chatv1.AttachRequest{UserId: bob.user, DeviceId: bob.id, Route: &chatv1.Route{Server: c.devices.addr, ConnId: old}})
		})
		check(t, err)
		_, err = call(c, bob.user, func(chat chatv1.ChatServiceClient, ctx context.Context) (*chatv1.DetachResponse, error) {
			return chat.Detach(ctx, &chatv1.DetachRequest{UserId: bob.user, DeviceId: bob.id, ConnId: old})
		})
		check(t, err)
		id := alice.mustSend(direct(bob), text())
		testkit.Eventually(t, 3*time.Second, "the message on the new connection", func() bool { return has(bob, id) })
	}
}

func userEvent(user string, e *userv1.UserEvent) *userv1.UserEvent {
	e.UserId, e.Meta = user, &commonv1.EventMeta{EventId: uuid.NewString()}
	return e
}

func testRemovedDevice(t *testing.T, c *cluster) {
	alice, bob := c.user(t), c.user(t)
	bobWeb := c.device(t, bob.user, web) // offline
	id := alice.mustSend(direct(bob), text())
	eventually(t, "the message", func() bool { return has(bob, id) })
	time.Sleep(500 * time.Millisecond)
	if c.rows(bob.user, "msg") == 0 {
		t.Error("deleted before the website had it")
	}
	bobWeb.connect()
	eventually(t, "the website", func() bool { return has(bobWeb, id) })
	c.people.changeUser(t, bob.user, func(p *person) { delete(p.devices, bobWeb.id) })
	c.publish(t, "user.events", bob.user, userEvent(bob.user, &userv1.UserEvent{Change: &userv1.UserEvent_DeviceRemoved{DeviceRemoved: &userv1.DeviceRemoved{DeviceId: bobWeb.id}}}))
	eventually(t, "the connection to be closed", bobWeb.closed.Load)
	next := alice.mustSend(direct(bob), text())
	eventually(t, "the next message", func() bool { return has(bob, next) })
	testkit.Eventually(t, c.cleanUp(), "nothing to wait for the removed device", func() bool { return c.rows(bob.user, "msg") == 0 })
	if has(bobWeb, next) {
		t.Error("a removed device got a message")
	}
}

func testDeletedAccount(t *testing.T, c *cluster) {
	alice, bob := c.user(t), c.user(t)
	bob.disconnect()
	alice.mustSend(direct(bob), text())
	c.people.changeUser(t, bob.user, func(p *person) { p.deleted = true })
	c.publish(t, "user.events", bob.user, userEvent(bob.user, &userv1.UserEvent{Change: &userv1.UserEvent_UserDeleted{UserDeleted: &userv1.UserDeleted{}}}))
	testkit.Eventually(t, 40*time.Second, "all rows to be deleted", func() bool {
		return c.rows(bob.user, "msg")+c.rows(bob.user, "id")+c.rows(bob.user, "last")+c.rows(bob.user, "dev")+c.rows(bob.user, "task")+c.left(bob.user).waiting() == 0
	})
	if _, result := alice.send(direct(bob), text()); result != chatv1.SendResult_SEND_RESULT_UNKNOWN_CHAT {
		t.Errorf("a message to a deleted account: %v", result)
	}
	resp, err := call(c, bob.user, func(chat chatv1.ChatServiceClient, ctx context.Context) (*chatv1.AppendResponse, error) {
		id := uuid.NewString()
		return chat.Append(ctx, &chatv1.AppendRequest{Items: []*chatv1.AppendItem{{UserId: bob.user, Entry: &chatv1.LogEntry{EntryId: id,
			Body: &chatv1.LogEntry_MissedCall{MissedCall: &chatv1.MissedCall{CallId: id, CallerId: alice.user, Chat: direct(alice)}}}}}})
	})
	if err != nil || resp.Results[0] != chatv1.AppendResult_APPEND_RESULT_DONE || c.rows(bob.user, "msg") != 0 {
		t.Errorf("a late copy: %v, %v", resp, err)
	}
}

func (c *cluster) reader(t *testing.T, topic string) *kgo.Client {
	client := must[*kgo.Client](t)(kgo.NewClient(kgo.SeedBrokers(strings.Split(c.brokers, ",")...), kgo.ConsumeTopics(topic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart())))
	t.Cleanup(client.Close)
	return client
}

func testBadRecords(t *testing.T, c *cluster) {
	alice, bob := c.user(t), c.user(t)
	check(t, c.kafka.ProduceSync(t.Context(), &kgo.Record{Topic: "chat.copies", Key: []byte(alice.user), Value: []byte{0xff}},
		&kgo.Record{Topic: "user.events", Key: []byte("x"), Value: []byte("rubbish")}).FirstErr())
	failed := c.reader(t, "failed.chat")
	topics := map[string]bool{}
	ctx, cancel := context.WithTimeout(t.Context(), soon)
	defer cancel()
	for len(topics) < 2 && ctx.Err() == nil {
		for r := range failed.PollFetches(ctx).RecordsAll() {
			var f commonv1.FailedRecord
			check(t, proto.Unmarshal(r.Value, &f))
			topics[f.Topic] = true
		}
	}
	if len(topics) != 2 {
		t.Errorf("failed records of %v", topics)
	}
	id := alice.mustSend(direct(bob), text()) // the rest goes on
	eventually(t, "the next message", func() bool { return has(bob, id) })
}

func testKafkaDown(t *testing.T, c *cluster) {
	alice, bob, carol := c.user(t), c.user(t), c.user(t)
	carol.disconnect()
	chat := c.team(t, alice, bob)
	brokers := strings.Split(c.brokers, ",")
	all := func(action string) {
		for _, addr := range brokers {
			container(t, action, addr)
		}
	}
	all("pause")
	resumed := false
	defer func() {
		if !resumed {
			all("unpause")
		}
	}()
	one := alice.mustSend(direct(bob), text())
	eventually(t, "a direct message without Kafka", func() bool { return has(bob, one) })
	offline := alice.mustSend(direct(carol), text())
	var group []string
	for range 5 {
		group = append(group, alice.mustSend(chat, text()))
	}
	time.Sleep(12 * time.Second) // longer than the producer waits
	if c.journal() {
		eventually(t, "the group's messages without Kafka", func() bool { return slices.Equal(bob.messagesFrom(alice, chat.Id), group) })
		if c.left(carol.user).tasks == 0 { // only Kafka can take the push
			t.Error("Kafka is not down")
		}
	} else if len(bob.messagesFrom(alice, chat.Id)) != 0 || c.rows(alice.user, "task") == 0 {
		t.Error("Kafka is not down")
	}
	all("unpause")
	resumed = true
	testkit.Eventually(t, 90*time.Second, "the group's messages", func() bool { return slices.Equal(bob.messagesFrom(alice, chat.Id), group) })
	testkit.Eventually(t, 60*time.Second, "the ticks", func() bool {
		return alice.ticked(bob.user, bob.user, delivered) == one && alice.ticked(bob.user, chat.Id, delivered) == group[4]
	})
	pushes := c.reader(t, "notify.push")
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	found := false
	for !found && ctx.Err() == nil {
		for r := range pushes.PollFetches(ctx).RecordsAll() {
			var p notificationv1.PushCommand
			check(t, proto.Unmarshal(r.Value, &p))
			found = found || p.GetMessage().GetMessageId() == offline && string(r.Key) == carol.user
		}
	}
	if !found {
		t.Error("the push for the phone that is offline is lost")
	}
	if err := bob.healthy(); err != nil {
		t.Error(err)
	}
}

// load is traffic whose result is checked at the end.
type load struct {
	c       *cluster
	people  []*device
	webs    []*device
	groups  []*commonv1.ChatRef
	members map[string][]*device
	sends   atomic.Int64
	reads   atomic.Int64
	stop    chan struct{}
	wg      sync.WaitGroup
}

// startLoad lets everybody write to everybody until finish. One of three messages
// is for a group.
func startLoad(t *testing.T, c *cluster, people, groups int) *load {
	return startTraffic(t, c, people, groups, 3)
}

// startTraffic is startLoad with one of oneOf messages for a group, as far as
// people are in one.
func startTraffic(t *testing.T, c *cluster, people, groups, oneOf int) *load {
	l := &load{c: c, members: map[string][]*device{}, stop: make(chan struct{})}
	var wg sync.WaitGroup
	l.people = make([]*device, people)
	l.webs = make([]*device, people/3)
	for i := range l.people {
		wg.Go(func() {
			l.people[i] = c.user(t)
			if i < len(l.webs) {
				l.webs[i] = c.device(t, l.people[i].user, web)
				l.webs[i].connect()
			}
		})
	}
	wg.Wait()
	for range groups {
		some := slices.Clone(l.people)
		rand.Shuffle(len(some), func(i, j int) { some[i], some[j] = some[j], some[i] })
		some = some[:min(len(some), 6)]
		chat := c.team(t, some...)
		l.groups = append(l.groups, chat)
		l.members[chat.Id] = some
	}
	for i, d := range l.people {
		if c.journal() {
			l.wg.Go(func() { l.read(d) })
		}
		for range 2 {
			l.wg.Go(func() {
				for {
					select {
					case <-l.stop:
						return
					case <-time.After(rand.N(100 * time.Millisecond)):
					}
					to := l.people[(i+1+rand.N(3))%len(l.people)]
					chat := direct(to)
					if len(l.groups) > 0 && rand.N(oneOf) == 0 {
						if g := l.groups[rand.N(len(l.groups))]; slices.Contains(l.members[g.Id], d) {
							chat = g
						}
					}
					if _, result := d.send(chat, text()); result != saved {
						d.problem(fmt.Sprintf("a message was refused: %v", result))
					}
					l.sends.Add(1)
				}
			})
		}
	}
	return l
}

// finish stops the traffic and checks that every message that was confirmed
// arrived at every device once, and in the order of its sender.
func (l *load) finish(t *testing.T) {
	t.Helper()
	close(l.stop)
	l.wg.Wait()
	all := append(slices.Clone(l.people), l.webs...)
	copies, wrong, again := 0, 0, 0
	for _, from := range l.people {
		for id, chain := range from.chains {
			var to []*device
			if chain.chat.Kind == commonv1.ChatKind_CHAT_KIND_GROUP {
				to = l.members[id]
			} else {
				to = l.people[slices.IndexFunc(l.people, func(d *device) bool { return d.user == id }):][:1]
			}
			for _, d := range all {
				chat := id
				switch {
				case d == from:
					continue
				case d.user == from.user: // the sender's other device
				case slices.ContainsFunc(to, func(x *device) bool { return x.user == d.user }):
					if chain.chat.Kind == commonv1.ChatKind_CHAT_KIND_DIRECT {
						chat = from.user
					}
				default:
					continue
				}
				deadline := time.Now().Add(90 * time.Second)
				for len(d.messagesFrom(from, chat)) < len(chain.ids) && time.Now().Before(deadline) {
					time.Sleep(50 * time.Millisecond)
				}
				got := d.messagesFrom(from, chat)
				copies += len(got)
				if !slices.Equal(got, chain.ids) {
					wrong++
					if wrong < 5 {
						missing := 0
						for _, id := range chain.ids {
							if !slices.Contains(got, id) {
								missing++
							}
						}
						t.Errorf("a device has %d messages of a chat, want %d; %d are missing (%v)", len(got), len(chain.ids), missing, chain.chat.Kind)
					}
				}
			}
		}
	}
	for _, d := range all {
		if err := d.healthy(); err != nil {
			t.Error(err)
		}
		d.mu.Lock()
		again += d.again
		d.mu.Unlock()
	}
	l.checkTicks(t)
	if l.c.journal() {
		l.checkReads(t)
	}
	late := 0
	for deadline := time.Now().Add(90 * time.Second); ; time.Sleep(time.Second) {
		var waiting []string
		late = 0
		for _, d := range l.people {
			now := l.c.left(d.user)
			late += now.late
			if now.waiting() > 0 {
				waiting = append(waiting, fmt.Sprintf("%s has %+v", d.user, now))
			}
		}
		if len(waiting) == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Errorf("after 90 s these rows still wait:\n%s", strings.Join(waiting, "\n"))
			break
		}
	}
	if late > 0 && !l.c.journal() && !strings.Contains(strings.Join(l.c.env, " "), "CHAT_SPLIT_RECEIPTS=true") {
		t.Errorf("%d ticks are left that every device has", late)
	}
	t.Logf("%d messages were confirmed, %d copies arrived, %d of groups came once more, %d chats were wrong, %d confirmed ticks wait for a later delete", l.sends.Load(), copies, again, wrong, late)
}

// checkTicks wants that each device of a sender knows that everybody has its last
// message of each chat.
func (l *load) checkTicks(t *testing.T) {
	t.Helper()
	ticks, missing := 0, 0
	deadline := time.Now().Add(90 * time.Second)
	for _, from := range l.people {
		mine := []*device{from}
		for _, d := range l.webs {
			if d.user == from.user {
				mine = append(mine, d)
			}
		}
		// The website has sent nothing, so it shows the ticks of the phone's messages.
		for id, chain := range from.chains {
			if len(chain.ids) == 0 {
				continue // it sent nothing there
			}
			to := []string{id}
			if chain.chat.Kind == commonv1.ChatKind_CHAT_KIND_GROUP {
				to = nil
				for _, d := range l.members[id] {
					if d.user != from.user {
						to = append(to, d.user)
					}
				}
			}
			last := chain.ids[len(chain.ids)-1]
			for _, d := range mine {
				for _, user := range to {
					for d.ticked(user, id, delivered) != last && time.Now().Before(deadline) {
						time.Sleep(50 * time.Millisecond)
					}
					if ticks++; d.ticked(user, id, delivered) != last {
						missing++
					}
				}
			}
		}
	}
	t.Logf("%d second ticks were checked, %d are missing", ticks, missing)
	if missing > 0 {
		t.Errorf("%d second ticks are missing", missing)
	}
}

// testCassandraDown stops all of Cassandra while people write. Nobody gets a
// single tick then, and nothing that was confirmed may be lost.
func testCassandraDown(t *testing.T, c *cluster) {
	l := startLoad(t, c, 12, 2)
	time.Sleep(2 * time.Second)
	nodes := []string{c.cassandraAddr}
	if c.copies > 0 {
		nodes = nil
		for _, n := range c.cassandra {
			nodes = append(nodes, n.Addr)
		}
	}
	for _, addr := range nodes {
		container(t, "pause", addr)
	}
	time.Sleep(3 * time.Second) // what was on its way is over
	before := l.sends.Load()
	time.Sleep(12 * time.Second)
	during := l.sends.Load() - before
	for _, addr := range nodes {
		container(t, "unpause", addr)
	}
	c.connectCassandra()
	if during > 0 {
		t.Errorf("%d messages were confirmed without a database", during)
	}
	time.Sleep(3 * time.Second)
	l.finish(t)
}

// testTicksOfEachDevice sends to somebody with two devices while different
// devices of the sender are online. A device that comes back gets what it missed.
func testTicksOfEachDevice(t *testing.T, c *cluster) {
	for _, tt := range []struct {
		name             string
		phone, web       bool // online while the ticks come
		receiverHasWeb   bool
		kafkaRepeatsThem bool
	}{
		{name: "phone online, website offline", phone: true},
		{name: "website online, phone offline", web: true},
		{name: "both offline"},
		{name: "both online", phone: true, web: true},
		{name: "receiver has two devices, records come twice", phone: true, receiverHasWeb: true, kafkaRepeatsThem: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			alice, bob := c.user(t), c.user(t)
			site := c.device(t, alice.user, web)
			site.connect()
			if tt.receiverHasWeb {
				c.device(t, bob.user, web).connect()
			}
			bob.disconnect()
			var last string
			for range 5 {
				last = alice.mustSend(direct(bob), text())
			}
			eventually(t, "the copies on the website", func() bool { return has(site, last) })
			if !tt.phone {
				alice.disconnect()
			}
			if !tt.web {
				site.disconnect()
			}
			bob.connect()
			eventually(t, "the messages", func() bool { return has(bob, last) })
			_, err := call(c, bob.user, func(chat chatv1.ChatServiceClient, ctx context.Context) (*chatv1.MarkReadResponse, error) {
				at := bob.find(func(e *chatv1.LogEntry) bool { return e.EntryId == last }).GetMessage().SavedAtMs
				return chat.MarkRead(ctx, &chatv1.MarkReadRequest{UserId: bob.user, DeviceId: bob.id, Chat: direct(alice),
					Read: []*chatv1.ReadUpTo{{SenderId: alice.user, UpTo: &commonv1.Position{SavedAtMs: at, MessageId: last}}}})
			})
			check(t, err)
			for _, d := range []*device{alice, site} {
				online := d == alice && tt.phone || d == site && tt.web
				if !online {
					time.Sleep(2 * time.Second)
					if d.ticked(bob.user, bob.user, delivered) == last {
						t.Error("a device that is offline has a tick")
					}
					d.connect()
				}
				for _, kind := range []chatv1.ReceiptKind{delivered, read} {
					eventually(t, "the ticks", func() bool { return d.ticked(bob.user, bob.user, kind) == last })
				}
			}
			if tt.kafkaRepeatsThem {
				c.repeat(t, alice.user, bob.user)
				time.Sleep(3 * time.Second)
			}
			for _, d := range []*device{alice, site, bob} {
				if err := d.healthy(); err != nil {
					t.Error(err)
				}
				for _, kind := range []chatv1.ReceiptKind{delivered, read} {
					if d != bob && d.ticked(bob.user, bob.user, kind) != last {
						t.Error("a tick went back")
					}
				}
			}
		})
	}
}

// repeat writes all records of Kafka that name one of the users again.
func (c *cluster) repeat(t *testing.T, users ...string) {
	var list []*kgo.Record
	for _, topic := range []string{"chat.copies", "chat.receipts"} {
		client, found := c.reader(t, topic), 0
		for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); {
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			records := client.PollFetches(ctx).Records()
			cancel()
			if len(records) == 0 && found > 0 {
				break // this is the end
			}
			for _, r := range records {
				if slices.ContainsFunc(users, func(u string) bool { return bytes.Contains(r.Value, []byte(u)) }) {
					list = append(list, &kgo.Record{Topic: topic, Key: r.Key, Value: r.Value, Headers: r.Headers})
					found++
				}
			}
		}
		if found == 0 {
			t.Errorf("no record of %s was found", topic)
		}
	}
	check(t, c.kafka.ProduceSync(t.Context(), list...).FirstErr())
	t.Logf("%d records were repeated", len(list))
}

// testLargeGroups sends to groups in which one of ten is offline at first.
func testLargeGroups(t *testing.T, c *cluster) {
	alice := c.user(t)
	others := make([]*device, 1000)
	var wg sync.WaitGroup
	places := make(chan struct{}, 32)
	for i := range others {
		wg.Go(func() {
			places <- struct{}{}
			defer func() { <-places }()
			others[i] = c.device(t, uuid.NewString(), phone)
			if i%10 != 9 {
				others[i].connect()
			}
		})
	}
	wg.Wait()
	for _, size := range []int{100, 500, 1000} {
		some := others[:size]
		chat := c.team(t, append([]*device{alice}, some...)...)
		start := time.Now()
		var ids []string
		for range 3 {
			ids = append(ids, alice.mustSend(chat, text()))
		}
		done := func(d *device) bool { return slices.Equal(d.messagesFrom(alice, chat.Id), ids) }
		ticks := func(want int) func() bool {
			return func() bool {
				n := 0
				for _, d := range some {
					if alice.ticked(d.user, chat.Id, delivered) == ids[2] {
						n++
					}
				}
				return n == want
			}
		}
		testkit.Eventually(t, 2*time.Minute, "the messages of a large group", func() bool {
			for i, d := range some {
				if i%10 != 9 && !done(d) {
					return false
				}
			}
			return true
		})
		all := time.Since(start)
		testkit.Eventually(t, 2*time.Minute, "a tick from everybody who is online", ticks(size-size/10))
		ticked := time.Since(start)
		for i, d := range some {
			if i%10 == 9 {
				d.connect()
			}
		}
		testkit.Eventually(t, 2*time.Minute, "a tick from everybody", ticks(size))
		for i, d := range some {
			if !done(d) {
				t.Errorf("somebody has %d of 3 messages", len(d.messagesFrom(alice, chat.Id)))
			}
			if err := d.healthy(); err != nil {
				t.Error(err)
			}
			if i%10 == 9 {
				d.disconnect()
			}
		}
		t.Logf("%d others: 3 messages were everywhere after %v, the ticks after %v", size, all.Round(time.Millisecond), ticked.Round(time.Millisecond))
	}
}

// testNodeAway stops one Cassandra node and one Kafka broker while people write.
// Two copies are left, and nobody may notice.
func testNodeAway(t *testing.T, c *cluster) {
	l := startLoad(t, c, 12, 2)
	for i := 1; i < c.copies; i++ { // not the first Cassandra node: the servers talk to that one
		time.Sleep(2 * time.Second)
		container(t, "pause", c.cassandra[i].Addr)
		container(t, "pause", c.kafkas[i].Addr)
		before := l.sends.Load()
		time.Sleep(15 * time.Second)
		during := l.sends.Load() - before
		container(t, "unpause", c.kafkas[i].Addr)
		container(t, "unpause", c.cassandra[i].Addr)
		t.Logf("node %d away: %d messages were confirmed in 15 s", i+1, during)
		if during == 0 {
			t.Error("nobody could write")
		}
	}
	l.finish(t)
}

func testRedisEmptied(t *testing.T, c *cluster) {
	l := startLoad(t, c, 9, 3)
	alice, bob, eve := c.user(t), c.user(t), c.user(t)
	chat := c.team(t, alice, bob, eve)
	c.people.changeUser(t, bob.user, func(p *person) { p.blocked[eve.user] = true })
	c.people.changeGroup(t, chat.Id, func(g *group) { delete(g.roles, eve.user) })
	for range 8 {
		check(t, c.redis.FlushAll(t.Context()).Err())
		hidden := eve.mustSend(direct(bob), text())
		after := alice.mustSend(chat, text())
		testkit.Eventually(t, 40*time.Second, "the message in the group", func() bool { return has(bob, after) })
		if has(bob, hidden) || has(eve, after) {
			t.Error("a message reached someone who must not get it")
		}
		time.Sleep(rand.N(time.Second))
	}
	l.finish(t)
}

// refused counts what a server wanted to do for users that have a newer master:
// Cassandra refused it, or, for a plain write, ZooKeeper did not confirm it.
func (c *cluster) refused(s *server) float64 {
	return c.metric(s, "chat_batch_result_total", `result="conflict"`) + c.metric(s, "chat_fenced_total", "") +
		c.metric(s, "chat_plain_write_total", `result="not_confirmed"`)
}

// testPausedMaster stops a master with SIGSTOP in the middle of its work, waits
// until another one has taken over, and lets it go on.
func testPausedMaster(t *testing.T, c *cluster) {
	l := startLoad(t, c, 24, 4)
	refused := 0.0
	const atLeast, atMost = 4, 12
	round := 0
	for ; round < atLeast || refused == 0 && round < atMost; round++ {
		time.Sleep(time.Second + rand.N(time.Second))
		c.waitForMasters()
		shard := []shardroute.ShardID{"s0", "s1"}[round%2]
		old, _ := c.watcher.Table().Master(shard)
		s := c.at(old.Addr)
		before := c.refused(s)
		s.signal(syscall.SIGSTOP)
		testkit.Eventually(t, 40*time.Second, "another master", func() bool {
			now, ok := c.watcher.Table().Master(shard)
			return ok && now.Epoch > old.Epoch
		})
		time.Sleep(time.Second) // the new one works for the same users
		s.signal(syscall.SIGCONT)
		time.Sleep(2 * time.Second)
		if after := c.refused(s); after > before {
			refused += after - before
		}
	}
	l.finish(t)
	t.Logf("%d pauses; writes and claims of old masters that were refused or not confirmed: %.0f", round, refused)
	if refused == 0 {
		t.Error("no old master tried to write; the test has shown nothing")
	}
}

// testKilledMasters kills masters at random moments, and starts them again.
func testKilledMasters(t *testing.T, c *cluster) {
	const kills = 20
	l := startLoad(t, c, 24, 4)
	before := time.Now()
	for i := range kills {
		time.Sleep(rand.N(1500 * time.Millisecond))
		var victim *server
		for victim == nil {
			if master, ok := c.watcher.Table().Master([]shardroute.ShardID{"s0", "s1"}[i%2]); ok {
				victim = c.at(master.Addr)
			}
			time.Sleep(10 * time.Millisecond)
		}
		victim.signal(syscall.SIGKILL)
		_ = victim.wait() // "killed"
		time.Sleep(rand.N(2 * time.Second))
		c.start(victim)
	}
	c.waitForMasters()
	time.Sleep(2 * time.Second)
	t.Logf("%d kills in %v", kills, time.Since(before).Round(time.Second))
	l.finish(t)
}

// testCleanStop stops each server as Docker does.
func testCleanStop(t *testing.T, c *cluster) {
	l := startLoad(t, c, 12, 2)
	for _, s := range c.servers {
		time.Sleep(time.Second)
		start := time.Now()
		s.signal(syscall.SIGTERM)
		if err := s.wait(); err != nil {
			t.Errorf("%s: %v", s.name, err)
		}
		if took := time.Since(start); took > 25*time.Second {
			t.Errorf("the stop took %v", took)
		}
		c.start(s)
		c.waitForMasters()
	}
	l.finish(t)
}

// testHandover lets one server become the master of both shards. When the others
// are back, one of them must take a shard, and its users hardly notice.
func testHandover(t *testing.T, c *cluster) {
	l := startLoad(t, c, 24, 4)
	senders := map[shardroute.ShardID]*device{} // one in each shard
	for len(senders) < 2 {
		d := c.user(t)
		master, _ := c.watcher.Table().MasterOf(uuid.MustParse(d.user))
		senders[master.Shard] = d
	}
	receiver := c.user(t)
	servers := func() int {
		a, _ := c.watcher.Table().Master("s0")
		b, _ := c.watcher.Table().Master("s1")
		if a.Addr == "" || b.Addr == "" {
			return 0
		}
		if a.Addr == b.Addr {
			return 1
		}
		return 2
	}

	for range 3 {
		c.waitForMasters()
		stay := c.servers[rand.N(len(c.servers))]
		var others []*server
		var stops sync.WaitGroup
		for _, s := range c.servers {
			if s != stay {
				others = append(others, s)
				stops.Go(func() {
					s.signal(syscall.SIGTERM)
					if err := s.wait(); err != nil {
						t.Errorf("%s: %v", s.name, err)
					}
				})
			}
		}
		stops.Wait()
		eventually(t, "one master for both shards", func() bool { return servers() == 1 })
		c.waitForMasters()
		before := c.watcher.Table()

		// Each sender sends one message after the other.
		stop := make(chan struct{})
		var longest sync.Map // time that one message needed, by shard
		var sending sync.WaitGroup
		for shard, from := range senders {
			sending.Go(func() {
				most := time.Duration(0)
				for {
					select {
					case <-stop:
						longest.Store(shard, most)
						return
					case <-time.After(20 * time.Millisecond):
					}
					start := time.Now()
					if _, result := from.send(direct(receiver), text()); result != saved {
						t.Errorf("result %v", result)
					}
					most = max(most, time.Since(start))
				}
			})
		}
		for _, s := range others {
			c.start(s)
		}
		testkit.Eventually(t, 40*time.Second, "each shard to have its own server", func() bool { return servers() == 2 })
		time.Sleep(time.Second)
		close(stop)
		sending.Wait()

		for shard := range senders {
			old, _ := before.Master(shard)
			now, _ := c.watcher.Table().Master(shard)
			value, _ := longest.Load(shard)
			most := value.(time.Duration)
			t.Logf("shard %s moved: %v; its slowest message needed %v", shard, now.Addr != old.Addr, most.Round(time.Millisecond))
			if now.Addr != old.Addr && (now.Epoch <= old.Epoch || most > 2*time.Second) {
				t.Errorf("epoch %d -> %d; a handover must be much quicker than the end of a session", old.Epoch, now.Epoch)
			}
		}
	}
	l.finish(t)
	if err := receiver.healthy(); err != nil {
		t.Error(err)
	}
}

// testNewShard adds a shard while people write. The candidates for it are not
// there, so its users wait; then it is removed again.
func testNewShard(t *testing.T, c *cluster) {
	l := startLoad(t, c, 12, 2)
	time.Sleep(time.Second)
	c.run("ring", "add", "s2")
	time.Sleep(3 * time.Second)
	c.run("ring", "remove", "s2")
	time.Sleep(time.Second)
	l.finish(t)
}
