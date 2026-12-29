package golden

import (
	"fmt"
	"strings"
	"testing/synctest"
	"time"

	"google.golang.org/protobuf/proto"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	groupv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/group/v1"
	notificationv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/notification/v1"
	userv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/user/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/access"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/actor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
)

var people = []string{"anna", "ben", "cora", "dan", "eve", "fay", "gus", "hal"}

func newEvent(topic string) proto.Message {
	switch topic {
	case "chat.copies", "chat.copies.retry":
		return &chatv1.CopyTask{}
	case "chat.receipts":
		return &chatv1.ReceiptBatch{}
	case "chat.media-links":
		return &chatv1.MediaLinkChanged{}
	case "notify.push":
		return &notificationv1.PushCommand{}
	case "user.events":
		return &userv1.UserEvent{}
	case "group.events":
		return &groupv1.GroupEvent{}
	}
	panic("no event for " + topic)
}

func text(s string) *chatv1.Content {
	return &chatv1.Content{Kind: &chatv1.Content_Text{Text: &chatv1.Text{Text: s}}}
}

func (w *world) edit(message, s string) *chatv1.Content {
	return &chatv1.Content{Kind: &chatv1.Content_Edit{Edit: &chatv1.Edit{TargetId: w.names.id("msg." + message), Text: s}}}
}

func (w *world) deletion(message string) *chatv1.Content {
	return &chatv1.Content{Kind: &chatv1.Content_Delete{Delete: &chatv1.Delete{TargetId: w.names.id("msg." + message)}}}
}

func (w *world) reaction(message, emoji string) *chatv1.Content {
	return &chatv1.Content{Kind: &chatv1.Content_Reaction{Reaction: &chatv1.Reaction{TargetId: w.names.id("msg." + message), Emoji: emoji}}}
}

func (w *world) block(user, other string, on bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.blocked[[2]string{w.names.id(user), w.names.id(other)}] = on
}

func (w *world) userEvent(user, id string, set func(*userv1.UserEvent)) {
	e := &userv1.UserEvent{UserId: w.names.id(user), Meta: &commonv1.EventMeta{EventId: w.names.id("event." + id), OccurredAtMs: time.Now().UnixMilli()}}
	set(e)
	w.publish("user.events", e.UserId, e)
}

func (w *world) groupEvent(group, id string, set func(*groupv1.GroupEvent)) {
	w.mu.Lock()
	version := w.groups[w.names.id(group)].Version
	w.mu.Unlock()
	e := &groupv1.GroupEvent{GroupId: w.names.id(group), ActorId: w.names.id("anna"),
		Meta: &commonv1.EventMeta{EventId: w.names.id("event." + id), OccurredAtMs: time.Now().UnixMilli(), Version: version}}
	set(e)
	w.publish("group.events", e.GroupId, e)
}

// append gives entries to logs, like other services do.
func (w *world) append(who string, items ...*chatv1.AppendItem) {
	_, _ = call(w, who, w.api.Append, &chatv1.AppendRequest{Items: items})
}

const pause = 50 * time.Millisecond

// script is everything that happens. A new part goes to the end: then the
// recording of the others stays as it is.
func (w *world) script() {
	id := w.names.id
	direct := func(user string) *commonv1.ChatRef { return userlog.Direct(id(user)) }
	team := userlog.Group(id("team"))
	anna, ben, cora, dan := w.device("anna.phone", 31*time.Millisecond), w.device("ben.phone", 37*time.Millisecond),
		w.device("cora.phone", 43*time.Millisecond), w.device("dan.phone", 53*time.Millisecond)
	w.groups[id("team")] = &access.GroupAcl{Known: true, Version: 1, Roles: map[string]access.Role{
		id("anna"): access.Admin, id("ben"): access.Member, id("cora"): access.Member, id("dan"): access.Member}}

	list := func(devices ...*device) (list []userlog.Listed) {
		for _, d := range devices {
			list = append(list, userlog.Listed{ID: d.id, Kind: d.kind, Active: true})
		}
		return list
	}
	knows := func(user string, devices ...*device) {
		w.mu.Lock()
		defer w.mu.Unlock()
		w.listed[id(user)] = list(devices...)
	}
	knows("anna", anna)
	knows("ben", ben)
	knows("cora", cora) // User does not answer for dan

	w.step("devices are registered", func() {
		for _, d := range []*device{anna, ben, cora, dan} {
			_ = d.register(nil)
		}
		_ = ben.register(nil) // again
		_, _ = call(w, "User", w.api.RegisterDevice, &chatv1.RegisterDeviceRequest{UserId: id("ben"), DeviceId: id("ben.what")})
		unknown := w.device("anna.unknown", 0)
		unknown.attach()
		unknown.cut(false)
	})
	w.step("phones connect", func() {
		for _, d := range []*device{anna, ben, cora, dan} {
			d.attach()
		}
	})
	w.step("a message to one person", func() { anna.send("hi", direct("ben"), text("hi ben")) })
	w.step("it is read", func() { ben.read(direct("anna"), "anna", "hi") })
	w.step("messages in both directions at once", func() {
		w.calls.Go(func() {
			for i := range 3 {
				anna.send(fmt.Sprintf("a%d", i), direct("ben"), text(fmt.Sprintf("message %d", i)))
				time.Sleep(3 * time.Millisecond)
			}
		})
		time.Sleep(time.Millisecond)
		c := text("an answer")
		c.ReplyTo = &chatv1.Reply{MessageId: id("msg.hi"), SenderId: id("anna"), Snippet: "hi ben"}
		c.Mentions, c.Forwarded = []string{id("anna")}, true
		ben.send("b0", direct("anna"), c)
	})
	w.step("read up to the last one, twice, and then an older one", func() {
		ben.read(direct("anna"), "anna", "a2")
		time.Sleep(pause)
		ben.read(direct("anna"), "anna", "a2")
		time.Sleep(pause)
		ben.read(direct("anna"), "anna", "a0")
	})
	w.step("a photo and a gif", func() {
		anna.send("photo", direct("ben"), &chatv1.Content{Kind: &chatv1.Content_Media{Media: &chatv1.Media{
			FileId: id("file.photo"), Kind: chatv1.MediaKind_MEDIA_KIND_PHOTO, Key: []byte("the key"), Sha256: []byte("the sum"), SizeBytes: 12345,
			MimeType: "image/jpeg", Preview: []byte("small"), Width: 640, Height: 480, Caption: "a photo"}}})
		time.Sleep(pause)
		anna.send("gif", direct("ben"), &chatv1.Content{Kind: &chatv1.Content_Gif{Gif: &chatv1.Gif{GiphyId: "x", Url: "https://media.giphy.com/x.gif"}}})
	})
	w.step("an edit, a reaction and a deletion", func() {
		anna.send("edit", direct("ben"), w.edit("a1", "message one"))
		time.Sleep(pause)
		ben.send("reaction", direct("anna"), w.reaction("a1", "+1"))
		time.Sleep(pause)
		ben.send("no reaction", direct("anna"), w.reaction("a1", ""))
		time.Sleep(pause)
		anna.send("delete photo", direct("ben"), w.deletion("photo"))
	})
	w.step("refusals", func() {
		ben.send("edit of another", direct("anna"), w.edit("a1", "not mine"))
		time.Sleep(pause)
		ben.send("edit of nothing", direct("anna"), w.edit("nothing", "?"))
		time.Sleep(pause)
		anna.sendAfter(id("msg.gif"), "a2", direct("ben"), text("message 2")) // a duplicate
		time.Sleep(pause)
		anna.sendAfter("", "early", direct("ben"), text("too early"))
		time.Sleep(pause)
		cora.sendAfter("", "a2", direct("ben"), text("the id of another"))
		time.Sleep(pause)
		cora.send("empty", direct("ben"), text(""))
		time.Sleep(pause)
		cora.send("to a group", userlog.Group(id("no group")), text("is anybody here?"))
		time.Sleep(pause)
		w.gone[id("eve")] = true
		cora.send("to nobody", direct("eve"), text("hello?"))
	})
	w.step("a message to a group", func() { anna.send("g0", team, text("hello team")) })
	w.step("it is read by two", func() {
		ben.read(team, "anna", "g0")
		time.Sleep(20 * time.Millisecond)
		cora.read(team, "anna", "g0")
	})
	w.step("more in the group", func() {
		ben.send("g1", team, text("hello from ben"))
		time.Sleep(pause)
		cora.send("g2", team, text("hello from cora"))
		time.Sleep(pause)
		anna.send("g3", team, w.deletion("g1")) // as an admin
		time.Sleep(pause)
		ben.send("g4", team, w.deletion("g2")) // refused
	})
	w.step("changes of the group", func() {
		w.groupEvent("team", "renamed", func(e *groupv1.GroupEvent) {
			e.Change = &groupv1.GroupEvent_InfoChanged{InfoChanged: &groupv1.InfoChanged{Name: "the team"}}
		})
		time.Sleep(time.Second)
		w.mu.Lock()
		g := w.groups[id("team")]
		g.Version, g.AdminsOnly = 2, true
		delete(g.Roles, id("dan"))
		w.mu.Unlock()
		w.groupEvent("team", "removed", func(e *groupv1.GroupEvent) {
			e.Change = &groupv1.GroupEvent_MembersRemoved{MembersRemoved: &groupv1.MembersRemoved{UserIds: []string{id("dan")}}}
		})
		time.Sleep(time.Second)
		dan.send("g5", team, text("may I?"))
		time.Sleep(pause)
		ben.send("g6", team, text("may I?"))
		time.Sleep(pause)
		dan.read(team, "anna", "g0")
		w.mu.Lock()
		g.AdminsOnly = false
		w.mu.Unlock()
	})
	w.step("cora is away for a short time", func() {
		cora.cut(true)
		time.Sleep(pause)
		ben.send("c0", direct("cora"), text("are you there?"))
		time.Sleep(2 * time.Second)
		cora.attach()
	})
	w.step("cora is away for a long time", func() {
		cora.cut(true)
		time.Sleep(pause)
		ben.send("c1", direct("cora"), text("and now?"))
		time.Sleep(pause)
		ben.send("c2", direct("cora"), text(strings.Repeat("long ", 100)))
		time.Sleep(pause)
		ben.send("c3", direct("cora"), w.deletion("c2"))
		time.Sleep(7 * time.Second)
		cora.attach()
	})
	w.step("the connection breaks without a word", func() {
		cora.cut(false)
		time.Sleep(pause)
		ben.send("c4", direct("cora"), text("hm"))
		time.Sleep(8 * time.Second)
		cora.attach()
	})
	benWeb := w.device("ben.web", 59*time.Millisecond)
	knows("dan", dan)
	knows("ben", ben, benWeb)
	w.step("ben links a website when nothing waits", func() {
		_ = benWeb.register(nil)
		w.userEvent("ben", "ben linked", func(e *userv1.UserEvent) {
			e.Change = &userv1.UserEvent_DeviceLinked{DeviceLinked: &userv1.DeviceLinked{DeviceId: benWeb.id, Kind: benWeb.kind}}
		})
		time.Sleep(pause)
		benWeb.attach()
	})
	w.step("both of ben's devices get everything", func() {
		anna.send("w0", direct("ben"), text("to both"))
		time.Sleep(pause)
		ben.send("w1", direct("anna"), text("from the phone"))
		time.Sleep(pause)
		benWeb.send("w2", direct("anna"), text("from the website"))
		time.Sleep(pause)
		benWeb.send("w3", team, text("from the website to all"))
	})
	w.step("ben reads on the website", func() {
		benWeb.read(direct("anna"), "anna", "w0")
		time.Sleep(pause)
		benWeb.read(direct("anna"), "anna", "w0")
	})
	w.step("ben deletes a chat", func() {
		for range 2 {
			_, _ = call(w, ben.name, w.api.DeleteChat, &chatv1.DeleteChatRequest{UserId: ben.user, DeviceId: ben.id, OpId: id("op.delete"),
				Chat: direct("anna"), UpToMs: time.Now().UnixMilli()})
			time.Sleep(pause)
		}
	})
	coraWeb := w.device("cora.web", 61*time.Millisecond)
	w.step("cora links a website while messages wait for her phone", func() {
		cora.cut(true)
		time.Sleep(pause)
		ben.send("u0", direct("cora"), text("first"))
		time.Sleep(pause)
		ben.send("u1", direct("cora"), text("second"))
		time.Sleep(time.Second)
		_ = coraWeb.register(nil)
		time.Sleep(pause)
		coraWeb.attach()
		time.Sleep(time.Second)
		ben.send("u2", direct("cora"), text("third"))
		time.Sleep(6 * time.Second)
		cora.attach()
	})
	w.step("ben blocks anna", func() {
		w.block("ben", "anna", true)
		w.userEvent("ben", "ben blocks", func(e *userv1.UserEvent) {
			e.Change = &userv1.UserEvent_BlocksChanged{BlocksChanged: &userv1.BlocksChanged{}}
		})
		time.Sleep(pause)
		anna.send("x0", direct("ben"), text("do you hear me?"))
		time.Sleep(pause)
		anna.send("x1", direct("ben"), w.reaction("x0", "?"))
		time.Sleep(pause)
		ben.send("x2", direct("anna"), text("no"))
	})
	w.step("ben unblocks anna", func() {
		w.block("ben", "anna", false)
		anna.send("x3", direct("ben"), text("and now?"))
		time.Sleep(pause)
		anna.send("x4", direct("ben"), w.edit("x0", "still hidden"))
	})
	// The actor tries again by itself after 100 to 200 ms. The app is faster.
	w.fuzzy("the answer of a save is lost", func() {
		w.fail("ben", "write", fault{takes: noAnswer})
		anna.send("f0", direct("ben"), text("saved, but nobody says so"))
		time.Sleep(time.Millisecond)
		anna.send("f0", direct("ben"), text("saved, but nobody says so"))
	})
	w.fuzzy("a save does not happen", func() {
		w.fail("ben", "write", fault{takes: noAnswer, effect: -1})
		anna.send("f1", direct("ben"), text("not saved"))
		time.Sleep(time.Millisecond)
		anna.send("f1", direct("ben"), text("not saved"))
	})
	w.fuzzy("a save happens much later", func() {
		w.fail("ben", "write", fault{takes: noAnswer, effect: 1500 * time.Millisecond})
		anna.send("f2", direct("ben"), text("late"))
		time.Sleep(time.Millisecond)
		anna.send("f2", direct("ben"), text("late"))
	})
	w.fuzzy("the answer of a save with ticks is lost", func() {
		anna.send("f3", direct("ben"), text("ticks"))
		time.Sleep(100 * time.Millisecond) // his phones have confirmed it
		w.fail("ben", "write", fault{takes: noAnswer})
	})
	w.fuzzy("a save with ticks does not happen", func() {
		anna.send("f4", direct("ben"), text("more ticks"))
		time.Sleep(100 * time.Millisecond)
		w.fail("ben", "write", fault{takes: noAnswer, effect: -1})
	})
	w.step("a hint cannot be written", func() {
		time.Sleep(6 * time.Minute) // all actors stop
		w.fail("ben", "put hint", fault{takes: 10 * time.Millisecond, effect: -1})
		anna.send("f5", direct("ben"), text("no hint"))
		time.Sleep(pause)
		anna.send("f5", direct("ben"), text("no hint"))
	})
	w.step("another master with warm copies", func() {
		old := w.takeover(true)
		anna.send("t0", direct("ben"), text("to the new master"))
		time.Sleep(pause)
		_, err := old.registry.Do(w.ctx, userlog.UserID(mustID(id("ben"))), actor.Ack{Device: userlog.DeviceID(mustID(ben.id)), Seq: 1})
		w.note("the old master", fmt.Sprintf("ack: %v", err))
		for _, prev := range []string{"t0", "f5"} { // it does not know t0
			answer, err := old.registry.Do(w.ctx, userlog.UserID(mustID(id("ben"))), actor.Send{Send: userlog.Send{
				SendRequest: &chatv1.SendRequest{Sender: &chatv1.Sender{UserId: anna.user, DeviceId: anna.id}, MessageId: id("msg.t1"),
					PrevId: id("msg." + prev), Content: text("to the old master")}, Chat: direct("anna")}})
			resp, _ := answer.(*chatv1.SendResponse)
			w.note("the old master", fmt.Sprintf("send after %s: %s %v", prev, w.names.text(resp), err))
			time.Sleep(pause)
		}
		old.over.Store(true)
		_, err = old.registry.Do(w.ctx, userlog.UserID(mustID(id("ben"))), actor.Wake{})
		w.note("the old master", fmt.Sprintf("wake: %v", err))
		old.leave()
		w.sweep()
	})
	w.step("another master without copies, while acks and tasks wait", func() {
		w.fail("ben", "write", fault{}) // the hint and the message are saved; the old master hears nothing
		w.calls.Go(func() { anna.send("t3", direct("ben"), text("in the middle")) })
		time.Sleep(20 * time.Millisecond)
		old := w.takeover(false)
		old.leave()
		time.Sleep(pause)
		w.sweep()
		time.Sleep(time.Second)
		anna.send("t3", direct("ben"), text("in the middle"))
		time.Sleep(pause)
		ben.attach()
		time.Sleep(pause)
		anna.attach()
	})
	benNew := w.device("ben.newphone", 41*time.Millisecond)
	w.step("ben gets a new phone", func() {
		ben.be(true)
		anna.send("n0", direct("ben"), text("not confirmed by the old phone"))
		time.Sleep(time.Second)
		_ = benNew.register(ben)
		time.Sleep(pause)
		w.userEvent("ben", "ben replaced", func(e *userv1.UserEvent) {
			e.Change = &userv1.UserEvent_DeviceRemoved{DeviceRemoved: &userv1.DeviceRemoved{DeviceId: ben.id,
				Reason: userv1.DeviceRemovedReason_DEVICE_REMOVED_REASON_REPLACED_BY_NEW_PHONE}}
		})
		time.Sleep(pause)
		benNew.attach()
		time.Sleep(pause)
		_ = ben.register(nil) // refused
		time.Sleep(pause)
		ben.attach() // refused
	})
	w.step("cora logs out", func() {
		w.userEvent("cora", "cora out", func(e *userv1.UserEvent) {
			e.Change = &userv1.UserEvent_DeviceLoggedOut{DeviceLoggedOut: &userv1.DeviceLoggedOut{DeviceId: cora.id}}
		})
		time.Sleep(time.Second)
		ben := benNew
		ben.send("o0", direct("cora"), text("for the time after"))
		time.Sleep(6 * time.Second)
		_ = cora.register(nil)
		time.Sleep(pause)
		cora.attach()
	})
	w.step("anna changes her profile", func() {
		w.userEvent("anna", "anna profile", func(e *userv1.UserEvent) {
			e.Change = &userv1.UserEvent_ProfileChanged{ProfileChanged: &userv1.ProfileChanged{DisplayName: "Anna"}}
		})
	})
	w.step("entries of other services", func() {
		missed := &chatv1.LogEntry{EntryId: id("call"), Body: &chatv1.LogEntry_MissedCall{MissedCall: &chatv1.MissedCall{
			CallId: id("call"), Chat: direct("anna"), CallerId: id("anna"), Video: true, StartedAtMs: time.Now().UnixMilli()}}}
		muted := &chatv1.LogEntry{EntryId: id("mute"), Body: &chatv1.LogEntry_ChatSettings{ChatSettings: &chatv1.ChatSettings{Chat: direct("anna"), MutedUntilMs: -1}}}
		w.append("Call", &chatv1.AppendItem{UserId: id("ben"), Entry: missed}, &chatv1.AppendItem{UserId: id("cora"), Entry: missed})
		time.Sleep(pause)
		w.append("Call", &chatv1.AppendItem{UserId: id("ben"), Entry: missed})
		time.Sleep(pause)
		w.append("Notification", &chatv1.AppendItem{UserId: id("ben"), Entry: muted})
	})
	w.step("records come twice", func() {
		copied := &chatv1.CopyTask{Meta: &commonv1.EventMeta{EventId: id("event.copy")}, SourceUserId: id("anna"), SourceSeq: 1,
			Message: &chatv1.Message{MessageId: id("msg.twice"), SenderId: id("anna"), SenderDeviceId: anna.id, SavedAtMs: time.Now().UnixMilli(), Content: text("twice")},
			Target:  &chatv1.CopyTask_Group{Group: &chatv1.GroupCopy{GroupId: id("team")}}}
		ticks := &chatv1.ReceiptBatch{Meta: &commonv1.EventMeta{EventId: id("event.ticks")}, ToUserId: id("anna"), Receipts: []*chatv1.Receipt{{
			Chat: direct("ben"), FromUserId: id("ben"), Kind: chatv1.ReceiptKind_RECEIPT_KIND_READ, UpTo: w.position("t3")}}}
		for range 2 {
			w.publish("chat.copies", id("anna"), copied)
			w.publish("chat.receipts", id("anna"), ticks)
			time.Sleep(time.Second)
		}
		w.publish("chat.receipts", id("anna"), &chatv1.ReceiptBatch{ToUserId: "nobody"})
		w.publish("chat.receipts", id("anna"), ticks) // two of the same event in one time
		w.publish("chat.receipts", id("anna"), ticks)
	})
	w.step("ticks of two people come together", func() {
		anna.send("two", team, text("both confirm at almost the same time"))
	})
	w.step("ben has two connected devices that confirm together", func() {
		anna.send("both", direct("ben"), text("for two devices"))
		time.Sleep(20 * time.Millisecond)
		benNew.ack()
		benWeb.ack()
	})
	w.step("the actors stop after five minutes, and load again", func() {
		time.Sleep(6 * time.Minute)
		anna.send("idle", direct("ben"), text("after the break"))
		time.Sleep(pause)
		anna.send("idle edit", direct("ben"), w.edit("hi", "too late"))
	})
	w.step("the devices are compared with User after a day", func() {
		knows("ben", benNew, w.device("ben.web2", 0)) // the website is not in use any more, and Chat does not know the other one
		time.Sleep(25 * time.Hour)
		anna.send("day", direct("ben"), text("a day later"))
	})
	fay, fayWeb := w.device("fay.phone", 47*time.Millisecond), w.device("fay.web", 67*time.Millisecond)
	knows("fay", fay)
	w.long("fay has more messages than fit into memory", func() {
		_ = fay.register(nil)
		time.Sleep(pause)
		item := func(i int) *chatv1.AppendItem {
			m := &chatv1.Message{MessageId: id(fmt.Sprintf("msg.bulk%d", i)), Chat: team, SenderId: id(people[i%4]), SenderDeviceId: anna.id,
				SavedAtMs: time.Now().UnixMilli(), Content: text(fmt.Sprintf("bulk %d", i))}
			return &chatv1.AppendItem{UserId: id("fay"), Entry: &chatv1.LogEntry{EntryId: m.MessageId, Body: &chatv1.LogEntry_Message{Message: m}}}
		}
		for i := 0; i < 1230; i += 41 {
			// The first one keeps the actor busy, so that the others wait and
			// come into the same batches each time.
			first := item(i)
			w.calls.Go(func() { w.append("Chat", first) })
			time.Sleep(time.Millisecond)
			var items []*chatv1.AppendItem
			for j := i + 1; j < i+41; j++ {
				items = append(items, item(j))
			}
			w.append("Chat", items...)
			time.Sleep(20 * time.Millisecond)
		}
		time.Sleep(6 * time.Minute)
	})
	w.long("fay gets them page by page", func() { fay.attach(); time.Sleep(10 * time.Second) })
	w.step("fay links a website and gets one more", func() {
		_ = fayWeb.register(nil)
		time.Sleep(pause)
		fayWeb.attach()
		time.Sleep(pause)
		anna.send("fay0", direct("fay"), text("hello fay"))
	})
	w.step("everything has expired", func() {
		cora.cut(true)
		time.Sleep(pause)
		benNew.send("old", direct("cora"), text("nobody will read this"))
		time.Sleep(31 * 24 * time.Hour)
		cora.attach()
		time.Sleep(pause)
		benNew.sendAfter(id("msg.old"), "o0", direct("cora"), text("an id that was forgotten"))
	})
	gus := w.device("gus.phone", 29*time.Millisecond)
	knows("gus", gus)
	w.step("an account is deleted", func() {
		_ = gus.register(nil)
		time.Sleep(pause)
		gus.attach()
		time.Sleep(pause)
		anna.send("gus0", direct("gus"), text("bye"))
		time.Sleep(time.Second)
		w.userEvent("gus", "gus deleted", func(e *userv1.UserEvent) {
			e.Change = &userv1.UserEvent_UserDeleted{UserDeleted: &userv1.UserDeleted{}}
		})
		time.Sleep(time.Second)
		anna.send("gus1", direct("gus"), text("still there?"))
		time.Sleep(pause)
		gus.attach()
		time.Sleep(pause)
		_ = gus.register(nil)
	})
	w.step("the memory is full", func() {
		w.budget.Add(1 << 30)
		anna.send("full", direct("ben"), text("somebody has to go"))
		time.Sleep(pause)
		anna.send("full2", direct("cora"), text("and again"))
		time.Sleep(time.Second)
		w.budget.Add(-1 << 30)
	})
	w.fuzzy("Kafka does not take a record", func() {
		w.failKafka("chat.copies", 1)
		anna.send("k0", direct("ben"), text("kafka is away"))
	})
	w.fuzzy("Cassandra is away while a new master looks for work", func() {
		w.failKafka("chat.copies", 1)
		w.calls.Go(func() { anna.send("k1", direct("ben"), text("kafka is away again")) })
		time.Sleep(10 * time.Millisecond)
		w.fail("ben", "load", fault{takes: 500 * time.Millisecond, effect: -1}, fault{takes: 500 * time.Millisecond, effect: -1})
		old := w.takeover(false)
		old.leave()
		w.sweep()
	})
	w.fuzzy("a copy waits for a master", func() {
		benNew.send("k2", team, text("there is no master for a moment"))
		w.mu.Lock()
		m := w.master
		w.master = nil
		w.mu.Unlock()
		time.Sleep(5 * pause) // so the second try, after 300 ms or more, is the first that works
		w.mu.Lock()
		w.master = m
		w.mu.Unlock()
	})
	for i, f := range []fault{{takes: noAnswer}, {takes: noAnswer, effect: -1}} {
		w.fuzzy(fmt.Sprintf("a copy has no answer, saved %t", f.effect == 0), func() {
			m := &chatv1.Message{MessageId: id(fmt.Sprintf("msg.k%d", i+3)), Chat: team, SenderId: id("dan"), SenderDeviceId: dan.id,
				SavedAtMs: time.Now().UnixMilli(), Content: text("only for cora")}
			item := &chatv1.AppendItem{UserId: id("cora"), Entry: &chatv1.LogEntry{EntryId: m.MessageId, Body: &chatv1.LogEntry_Message{Message: m}}}
			w.fail("cora", "write", f)
			w.append("Chat", item)
			time.Sleep(time.Millisecond)
			w.append("Chat", item)
		})
	}
	hal, halWeb := w.device("hal.phone", 39*time.Millisecond), w.device("hal.web", 71*time.Millisecond)
	knows("hal", hal, halWeb)
	w.step("a message is read before it is confirmed, and before the phone is notified", func() {
		_ = hal.register(nil)
		_ = halWeb.register(nil)
		time.Sleep(pause)
		halWeb.attach()
		time.Sleep(pause)
		anna.send("hal0", direct("hal"), text("only the website is there"))
		time.Sleep(20 * time.Millisecond)
		halWeb.read(direct("anna"), "anna", "hal0")
		time.Sleep(6 * time.Second)
	})
	w.step("a message is read on the website while the phone is silent", func() {
		hal.be(true)
		hal.attach()
		time.Sleep(pause)
		anna.send("silent", direct("hal"), text("the notification waits for the phone"))
		time.Sleep(time.Second)
		halWeb.read(direct("anna"), "anna", "silent") // so there is nothing to notify
		time.Sleep(6 * time.Second)
		hal.be(false)
		hal.ack()
		time.Sleep(time.Second)
		hal.cut(true)
	})
	w.step("ticks and a message wait for the same batch", func() {
		ticks := &chatv1.LogEntry{EntryId: id("ticks"), Body: &chatv1.LogEntry_Receipts{Receipts: &chatv1.Receipts{Receipts: []*chatv1.Receipt{{
			Chat: direct("anna"), FromUserId: id("anna"), Kind: chatv1.ReceiptKind_RECEIPT_KIND_READ, UpTo: w.position("hal0")}}}}}
		m := &chatv1.Message{MessageId: id("msg.after ticks"), Chat: team, SenderId: id("dan"), SenderDeviceId: dan.id,
			SavedAtMs: time.Now().UnixMilli(), Content: text("the ticks came first")}
		w.calls.Go(func() { anna.send("busy", direct("hal"), text("keeps the actor busy")) })
		time.Sleep(time.Millisecond)
		w.calls.Go(func() { w.append("Chat", &chatv1.AppendItem{UserId: id("hal"), Entry: ticks}) })
		time.Sleep(time.Millisecond)
		w.append("Chat", &chatv1.AppendItem{UserId: id("hal"), Entry: &chatv1.LogEntry{EntryId: m.MessageId, Body: &chatv1.LogEntry_Message{Message: m}}})
	})
	w.step("a device confirms more than there is", func() {
		_, _ = call(w, halWeb.name, w.api.AckLog, &chatv1.AckLogRequest{UserId: halWeb.user, DeviceId: halWeb.id, Seq: 1000})
		time.Sleep(time.Second)
		anna.send("hal1", direct("hal"), text("one more"))
		time.Sleep(time.Second)
		halWeb.attach()
	})
	w.step("a request comes in while the actor stops", func() {
		w.fail("hal", "delete hints", fault{during: func() { anna.send("hal2", direct("hal"), text("wait for me")) }})
		time.Sleep(6 * time.Minute)
		_ = halWeb.register(nil) // the actor starts again
		anna.send("hal2b", direct("hal"), text("with tasks, so there is a hint"))
		w.fail("hal", "delete hints", fault{during: func() { // and this one makes no tasks
			w.append("Notification", &chatv1.AppendItem{UserId: id("hal"), Entry: &chatv1.LogEntry{EntryId: id("muted"),
				Body: &chatv1.LogEntry_ChatSettings{ChatSettings: &chatv1.ChatSettings{Chat: direct("anna"), MutedUntilMs: -1}}}})
		}})
		time.Sleep(12 * time.Minute)
	})
	w.fuzzy("an account is deleted while a message waits for Kafka", func() {
		// Nothing may be saved near the end of the random wait: no ack, and no
		// other finished task.
		halWeb.cut(true)
		w.failKafka("chat.copies", 1)
		w.failKafka("notify.push", 1)
		anna.send("hal3", direct("hal"), text("too late"))
		w.userEvent("hal", "hal deleted", func(e *userv1.UserEvent) {
			e.Change = &userv1.UserEvent_UserDeleted{UserDeleted: &userv1.UserDeleted{}}
		})
	})
	w.step("the server stops while acks wait", func() {
		anna.send("end", direct("ben"), text("the last one"))
		time.Sleep(80 * time.Millisecond) // confirmed, but not saved
		w.mu.Lock()
		m := w.master
		w.master = nil
		w.mu.Unlock()
		m.registry.Close()
		_, err := m.registry.Do(w.ctx, userlog.UserID(mustID(id("ben"))), actor.Wake{})
		w.note("the server", fmt.Sprintf("wake: %v", err))
		anna.send("too late", direct("ben"), text("nobody is there"))
	})
	synctest.Wait()
}

func mustID(text string) [16]byte {
	id, err := userlog.ParseID[userlog.UserID](text)
	if err != nil {
		panic(err)
	}
	return id
}

func (w *world) failKafka(topic string, times int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for range times {
		w.faults["kafka "+topic] = append(w.faults["kafka "+topic], fault{})
	}
}
