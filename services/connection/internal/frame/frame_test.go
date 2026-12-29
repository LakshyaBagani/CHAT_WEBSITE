package frame_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	callv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/call/v1"
	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	connectionv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/connection/v1"
	groupv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/group/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/connection/internal/frame"
)

var update = flag.Bool("update", false, "write the golden files of the frames from the server")

const (
	me      = "01970000-0000-7000-8000-000000000001"
	friend  = "01970000-0000-7000-8000-000000000002"
	device  = "01970000-0000-7000-8000-00000000000d"
	group   = "01970000-0000-7000-8000-00000000000a"
	first   = "01970000-0000-7000-8000-0000000000a1"
	second  = "01970000-0000-7000-8000-0000000000a2"
	call    = "01970000-0000-7000-8000-0000000000c1"
	file    = "5b3c1f0e-8f6e-4a57-9d3b-0d9b5f1f2a11"
	savedAt = 1766650000000
)

var (
	direct  = &commonv1.ChatRef{Kind: commonv1.ChatKind_CHAT_KIND_DIRECT, Id: friend}
	inGroup = &commonv1.ChatRef{Kind: commonv1.ChatKind_CHAT_KIND_GROUP, Id: group}
	upTo    = &commonv1.Position{SavedAtMs: savedAt, MessageId: first}
)

func golden(t *testing.T, name string) frame.In {
	t.Helper()
	p, err := os.ReadFile(filepath.Join("testdata", "in", name+".json"))
	if err != nil {
		t.Fatal(err)
	}
	in, err := frame.Decode(p)
	if err != nil {
		t.Fatalf("Decode(%s): %v", name, err)
	}
	return in
}

func wantProto(t *testing.T, got, want proto.Message, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("error %v", err)
	}
	if !proto.Equal(got, want) {
		t.Errorf("got  %v\nwant %v", got, want)
	}
}

func TestFramesFromTheApp(t *testing.T) {
	t.Parallel()
	send := func(c *chatv1.Content) *chatv1.SendRequest {
		return &chatv1.SendRequest{MessageId: second, PrevId: first, Chat: direct, Content: c}
	}
	media := &chatv1.Media{
		FileId: file, Kind: chatv1.MediaKind_MEDIA_KIND_PHOTO, Key: []byte("key"), Sha256: []byte("sha"),
		SizeBytes: 1234, MimeType: "image/jpeg", FileName: "a.jpg", Preview: []byte("pre"), Width: 640, Height: 480, Caption: "Look",
	}
	text := send(&chatv1.Content{
		Kind: &chatv1.Content_Text{Text: &chatv1.Text{Text: "Hello"}}, Mentions: []string{friend}, Forwarded: true,
		ReplyTo: &chatv1.Reply{MessageId: first, SenderId: friend, Snippet: "Hi"},
	})
	text.Chat, text.PrevId = inGroup, ""
	for name, want := range map[string]*chatv1.SendRequest{
		"text":     text,
		"media":    send(&chatv1.Content{Kind: &chatv1.Content_Media{Media: media}}),
		"gif":      send(&chatv1.Content{Kind: &chatv1.Content_Gif{Gif: &chatv1.Gif{GiphyId: "g1", Url: "https://media.giphy.com/media/g1/giphy.gif", Width: 200, Height: 100}}}),
		"edit":     send(&chatv1.Content{Kind: &chatv1.Content_Edit{Edit: &chatv1.Edit{TargetId: first, Text: "Hello!"}}}),
		"delete":   send(&chatv1.Content{Kind: &chatv1.Content_Delete{Delete: &chatv1.Delete{TargetId: first}}}),
		"reaction": send(&chatv1.Content{Kind: &chatv1.Content_Reaction{Reaction: &chatv1.Reaction{TargetId: first, Emoji: "👍"}}}),
	} {
		t.Run("msg.send "+name, func(t *testing.T) {
			got, err := golden(t, "msg.send."+name).Send()
			wantProto(t, got, want, err)
		})
	}

	hello, err := golden(t, "hello").Hello()
	if want := (frame.HelloData{SavedSeq: 812, AppOpen: true}); err != nil || hello != want {
		t.Errorf("hello = %+v, %v", hello, err)
	}
	if in := golden(t, "ping"); in.Type != frame.Ping || in.ID != "p1" {
		t.Errorf("ping: type %s, id %s", in.Type, in.ID)
	}
	token, err := golden(t, "auth.refresh").AccessToken()
	if err != nil || token.Reveal() != "header.claims.signature" {
		t.Errorf("auth.refresh: %v", err)
	}
	if strings.Contains(fmt.Sprintf("%v %+v", token, token), "claims") {
		t.Error("a token can be printed")
	}
	if seq, err := golden(t, "log.ack").LogAck(); err != nil || seq != 815 {
		t.Errorf("log.ack = %d, %v", seq, err)
	}
	read, err := golden(t, "chat.read").MarkRead()
	wantProto(t, read, &chatv1.MarkReadRequest{Chat: direct, Read: []*chatv1.ReadUpTo{{SenderId: friend, UpTo: upTo}}}, err)
	deleted, err := golden(t, "chat.delete").DeleteChat()
	wantProto(t, deleted, &chatv1.DeleteChatRequest{OpId: second, Chat: inGroup, UpToMs: savedAt}, err)
	if open, err := golden(t, "app.state").Open(); err != nil || open {
		t.Errorf("app.state = %v, %v", open, err)
	}
	chat, err := golden(t, "presence.watch").Chat()
	wantProto(t, chat, direct, err)
	if in := golden(t, "presence.unwatch"); in.Type != frame.PresenceUnwatch {
		t.Errorf("presence.unwatch: %s", in.Type)
	}
	chat, kind, err := golden(t, "typing").Typing()
	wantProto(t, chat, inGroup, err)
	if kind != connectionv1.TypingKind_TYPING_KIND_VOICE {
		t.Errorf("typing: %v", kind)
	}
	start, err := golden(t, "call.start").StartCall()
	wantProto(t, start, &callv1.StartRequest{CallId: call, Chat: direct, Video: true}, err)
	for _, name := range []string{"call.ringing", "call.accept", "call.hangup", "call.join"} {
		if id, err := golden(t, name).CallID(); err != nil || id != call {
			t.Errorf("%s = %s, %v", name, id, err)
		}
	}
	if id, busy, err := golden(t, "call.decline").DeclineCall(); err != nil || id != call || !busy {
		t.Errorf("call.decline = %s, %v, %v", id, busy, err)
	}
	id, payload, err := golden(t, "call.signal").Signal()
	var compact bytes.Buffer
	_ = json.Compact(&compact, payload)
	if err != nil || id != call || compact.String() != `{"type":"offer","sdp":"v=0"}` {
		t.Errorf("call.signal = %s, %s, %v", id, payload, err)
	}
}

func event(e any) *connectionv1.ServerEvent {
	switch e := e.(type) {
	case *connectionv1.PresenceUpdate:
		return &connectionv1.ServerEvent{Event: &connectionv1.ServerEvent_Presence{Presence: e}}
	case *connectionv1.TypingUpdate:
		return &connectionv1.ServerEvent{Event: &connectionv1.ServerEvent_Typing{Typing: e}}
	case *connectionv1.CallIncoming:
		return &connectionv1.ServerEvent{Event: &connectionv1.ServerEvent_CallIncoming{CallIncoming: e}}
	case *connectionv1.CallRinging:
		return &connectionv1.ServerEvent{Event: &connectionv1.ServerEvent_CallRinging{CallRinging: e}}
	case *connectionv1.CallAccepted:
		return &connectionv1.ServerEvent{Event: &connectionv1.ServerEvent_CallAccepted{CallAccepted: e}}
	case *connectionv1.CallStopped:
		return &connectionv1.ServerEvent{Event: &connectionv1.ServerEvent_CallStopped{CallStopped: e}}
	case *connectionv1.CallSignal:
		return &connectionv1.ServerEvent{Event: &connectionv1.ServerEvent_CallSignal{CallSignal: e}}
	case *connectionv1.CallAvailable:
		return &connectionv1.ServerEvent{Event: &connectionv1.ServerEvent_CallAvailable{CallAvailable: e}}
	case *connectionv1.TransferUpdate:
		return &connectionv1.ServerEvent{Event: &connectionv1.ServerEvent_Transfer{Transfer: e}}
	case *connectionv1.MediaRequested:
		return &connectionv1.ServerEvent{Event: &connectionv1.ServerEvent_MediaRequested{MediaRequested: e}}
	case *connectionv1.MediaReady:
		return &connectionv1.ServerEvent{Event: &connectionv1.ServerEvent_MediaReady{MediaReady: e}}
	case []*chatv1.LogEntry:
		return &connectionv1.ServerEvent{Event: &connectionv1.ServerEvent_LogBatch{LogBatch: &connectionv1.LogBatch{Entries: e}}}
	}
	panic(fmt.Sprintf("no event for %T", e))
}

func message(c *chatv1.Content) *chatv1.LogEntry {
	return &chatv1.LogEntry{EntryId: second, Body: &chatv1.LogEntry_Message{Message: &chatv1.Message{
		MessageId: second, Chat: direct, SenderId: friend, SenderDeviceId: device, PrevId: first, SavedAtMs: savedAt, Content: c,
	}}}
}

func change(g *groupv1.GroupEvent) *chatv1.LogEntry {
	g.Meta, g.GroupId, g.ActorId = &commonv1.EventMeta{Version: 7}, group, friend
	return &chatv1.LogEntry{EntryId: second, Body: &chatv1.LogEntry_GroupEvent{GroupEvent: g}}
}

func entries() []*chatv1.LogEntry {
	text := message(&chatv1.Content{
		Kind:    &chatv1.Content_Text{Text: &chatv1.Text{Text: "Hi <b> & bye"}},
		ReplyTo: &chatv1.Reply{MessageId: first, SenderId: me, Snippet: "Hello"}, Mentions: []string{me},
	})
	text.GetMessage().PrevId = ""
	own := message(nil)
	own.Own = true
	all := []*chatv1.LogEntry{
		text,
		message(&chatv1.Content{Forwarded: true, Kind: &chatv1.Content_Media{Media: &chatv1.Media{
			FileId: file, Kind: chatv1.MediaKind_MEDIA_KIND_VOICE, Key: []byte("key"), Sha256: []byte("sha"), SizeBytes: 9,
			MimeType: "audio/ogg", FileName: "a.ogg", DurationMs: 1500,
		}}}),
		message(&chatv1.Content{Kind: &chatv1.Content_Gif{Gif: &chatv1.Gif{GiphyId: "g1", Url: "https://giphy.com/g1", Width: 2, Height: 1}}}),
		message(&chatv1.Content{Kind: &chatv1.Content_Edit{Edit: &chatv1.Edit{TargetId: first, Text: "New"}}}),
		message(&chatv1.Content{Kind: &chatv1.Content_Delete{Delete: &chatv1.Delete{TargetId: first, TargetSenderId: friend, TargetSavedAtMs: savedAt, ByAdmin: true}}}),
		message(&chatv1.Content{Kind: &chatv1.Content_Reaction{Reaction: &chatv1.Reaction{TargetId: first, Emoji: "👍"}}}),
		own,
		{EntryId: second, Body: &chatv1.LogEntry_Receipts{Receipts: &chatv1.Receipts{Receipts: []*chatv1.Receipt{
			{Chat: direct, FromUserId: friend, Kind: chatv1.ReceiptKind_RECEIPT_KIND_DELIVERED, UpTo: upTo},
			{Chat: inGroup, FromUserId: friend, Kind: chatv1.ReceiptKind_RECEIPT_KIND_READ, UpTo: upTo},
		}}}},
		{EntryId: second, Body: &chatv1.LogEntry_ReadSync{ReadSync: &chatv1.ReadSync{Chat: direct, Read: []*chatv1.ReadUpTo{{SenderId: friend, UpTo: upTo}}}}},
		{EntryId: second, Body: &chatv1.LogEntry_ChatDeleted{ChatDeleted: &chatv1.ChatDeleted{Chat: inGroup, UpToMs: savedAt}}},
		change(&groupv1.GroupEvent{Change: &groupv1.GroupEvent_Created{Created: &groupv1.GroupCreated{Name: "Trip", MemberIds: []string{me, friend}}}}),
		change(&groupv1.GroupEvent{Change: &groupv1.GroupEvent_MembersAdded{MembersAdded: &groupv1.MembersAdded{UserIds: []string{me}}}}),
		change(&groupv1.GroupEvent{Change: &groupv1.GroupEvent_MembersRemoved{MembersRemoved: &groupv1.MembersRemoved{UserIds: []string{friend}, Left: true}}}),
		change(&groupv1.GroupEvent{Change: &groupv1.GroupEvent_RoleChanged{RoleChanged: &groupv1.RoleChanged{UserId: me, Role: groupv1.Role_ROLE_ADMIN}}}),
		change(&groupv1.GroupEvent{Change: &groupv1.GroupEvent_InfoChanged{InfoChanged: &groupv1.InfoChanged{Name: "Trip 2", Description: "June"}}}),
		change(&groupv1.GroupEvent{Change: &groupv1.GroupEvent_PolicyChanged{PolicyChanged: &groupv1.PolicyChanged{
			SendPolicy: groupv1.Policy_POLICY_ALL_MEMBERS, EditInfoPolicy: groupv1.Policy_POLICY_ADMINS, AddMembersPolicy: groupv1.Policy_POLICY_ADMINS,
		}}}),
		{EntryId: second, Body: &chatv1.LogEntry_AccountChanged{AccountChanged: &chatv1.AccountChanged{Area: chatv1.AccountArea_ACCOUNT_AREA_BLOCKS}}},
		{EntryId: second, Body: &chatv1.LogEntry_MissedCall{MissedCall: &chatv1.MissedCall{CallId: call, Chat: direct, CallerId: friend, Video: true, StartedAtMs: savedAt}}},
		{EntryId: second, Body: &chatv1.LogEntry_ChatSettings{ChatSettings: &chatv1.ChatSettings{Chat: direct, MutedUntilMs: -1}}},
		{EntryId: second}, // a kind that this server does not know
	}
	for i, e := range all {
		e.Seq = int64(812 + i)
	}
	return all
}

func framesToTheApp(t *testing.T) map[string]frame.Out {
	t.Helper()
	now := time.UnixMilli(savedAt)
	ice := &callv1.Access{Access: &callv1.Access_Ice{Ice: &callv1.IceAccess{
		Servers: []*callv1.IceServer{{Urls: []string{"turn:localhost:13478"}, Username: "u", Credential: "c"}}, ExpiresAtMs: savedAt,
	}}}
	livekit := &callv1.Access{Access: &callv1.Access_Livekit{Livekit: &callv1.LiveKitAccess{Url: "ws://localhost:17880", Token: "t"}}}
	all := map[string]frame.Out{
		"welcome":                   frame.NewWelcome("h1", device, now),
		"pong":                      frame.NewPong("p1"),
		"ok":                        frame.NewOK("s1"),
		"error.rate_limited":        frame.NewError("m1", frame.RateLimited, 1500*time.Microsecond),
		"error.unavailable":         frame.NewError("m1", frame.Unavailable, 0),
		"error.busy":                frame.NewError("m1", frame.Busy, 0),
		"error.bad_request":         frame.NewError("m1", frame.BadRequest, 0),
		"error.forbidden":           frame.NewError("m1", frame.Forbidden, 0),
		"error.not_found":           frame.NewError("m1", frame.NotFound, 0),
		"msg.ack":                   frame.NewSendResult(second, &chatv1.SendResponse{Result: chatv1.SendResult_SEND_RESULT_SAVED, SavedAtMs: savedAt}),
		"msg.ack.duplicate":         frame.NewSendResult(second, &chatv1.SendResponse{Result: chatv1.SendResult_SEND_RESULT_DUPLICATE, SavedAtMs: savedAt}),
		"presence.watching":         frame.NewPresenceWatching("w1", true, &connectionv1.PresenceUpdate{UserId: friend, LastSeenMs: savedAt}),
		"presence.watching.unknown": frame.NewPresenceWatching("w1", true, nil),
		"call.started": frame.NewCallStarted("c1", &callv1.StartResponse{
			Result: callv1.CallResult_CALL_RESULT_OK, CallId: call, Access: ice, RingUntilMs: savedAt,
		}),
		"call.joined.direct":             frame.NewCallJoined("c2", callv1.CallResult_CALL_RESULT_OK, ice, &callv1.Device{UserId: friend, DeviceId: device}),
		"call.joined.group":              frame.NewCallJoined("c6", callv1.CallResult_CALL_RESULT_OK, livekit, nil),
		"call.joined.answered_elsewhere": frame.NewCallJoined("c2", callv1.CallResult_CALL_RESULT_ANSWERED_ELSEWHERE, nil, nil),
	}
	for n, name := range chatv1.SendResult_name {
		r := chatv1.SendResult(n)
		if r > chatv1.SendResult_SEND_RESULT_DUPLICATE {
			resp := &chatv1.SendResponse{Result: r}
			if r == chatv1.SendResult_SEND_RESULT_PREV_MISSING {
				resp.LastId = first
			}
			all["msg.reject."+strings.ToLower(strings.TrimPrefix(name, "SEND_RESULT_"))] = frame.NewSendResult(second, resp)
		}
	}
	for name, e := range map[string]any{
		"log.batch":       entries(),
		"presence.update": &connectionv1.PresenceUpdate{UserId: friend, Online: true},
		"typing.update":   &connectionv1.TypingUpdate{Chat: inGroup, UserId: friend, Kind: connectionv1.TypingKind_TYPING_KIND_TEXT},
		"call.incoming":   &connectionv1.CallIncoming{CallId: call, Chat: direct, CallerId: friend, Video: true, ExpiresAtMs: savedAt},
		"call.ringing":    &connectionv1.CallRinging{CallId: call, UserId: friend},
		"call.accepted":   &connectionv1.CallAccepted{CallId: call, UserId: friend, DeviceId: device},
		"call.stopped":    &connectionv1.CallStopped{CallId: call, Reason: connectionv1.CallStopReason_CALL_STOP_REASON_ANSWERED_ELSEWHERE},
		"call.signal":     &connectionv1.CallSignal{CallId: call, FromUserId: friend, FromDeviceId: device, Payload: []byte(`{"sdp":"v=0"}`)},
		"call.available":  &connectionv1.CallAvailable{CallId: call, GroupId: group, CallerId: friend, Active: true},
		"transfer.update": &connectionv1.TransferUpdate{TransferId: first, State: connectionv1.TransferState_TRANSFER_STATE_PART_READY, Part: 3},
		"media.requested": &connectionv1.MediaRequested{RequestId: first, FileId: file, MessageId: second},
		"media.ready":     &connectionv1.MediaReady{RequestId: first},
	} {
		out, err := frame.Event(event(e))
		if err != nil || len(out) != 1 {
			t.Fatalf("Event(%s) = %d frames, %v", name, len(out), err)
		}
		all[name] = out[0]
	}
	return all
}

func TestFramesToTheApp(t *testing.T) {
	t.Parallel()
	for name, out := range framesToTheApp(t) {
		var got bytes.Buffer
		if err := json.Indent(&got, out.Body, "", "  "); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		got.WriteByte('\n')
		path := filepath.Join("testdata", "out", name+".json")
		if *update {
			if err := os.WriteFile(path, got.Bytes(), 0o644); err != nil {
				t.Fatal(err)
			}
		}
		want, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got.Bytes(), want) {
			t.Errorf("%s:\ngot  %s\nwant %s", name, got.Bytes(), want)
		}
		if !strings.HasPrefix(name, string(out.Type)) {
			t.Errorf("%s has type %s", name, out.Type)
		}
	}
}

// The golden files must cover exactly the frames of the contract.
func TestGoldenFilesCoverTheContract(t *testing.T) {
	t.Parallel()
	doc, err := os.ReadFile("../../../../docs/contracts/websocket.md")
	if err != nil {
		t.Skip("the contract is not here: ", err)
	}
	section := func(from, to string) string {
		_, rest, ok1 := strings.Cut(string(doc), from)
		part, _, ok2 := strings.Cut(rest, to)
		if !ok1 || !ok2 {
			t.Fatalf("no section %q", from)
		}
		part, _, _ = strings.Cut(part, "\n### ")
		part, _, _ = strings.Cut(part, "\n`msg.reject` reasons")
		return part
	}
	row := regexp.MustCompile("(?m)^\\| (`[^|]*`) \\|")
	name := regexp.MustCompile("`([a-z._]+)`")
	for dir, text := range map[string]string{
		"in":  section("## 2. Frames from the app", "## 3."),
		"out": section("## 3. Frames from the server", "## 4."),
	} {
		var want []string
		for _, r := range row.FindAllStringSubmatch(text, -1) {
			for _, n := range name.FindAllStringSubmatch(r[1], -1) {
				want = append(want, n[1])
			}
		}
		var got []string
		files, _ := filepath.Glob(filepath.Join("testdata", dir, "*.json"))
		for _, f := range files {
			var e struct{ Type string }
			p, err := os.ReadFile(f)
			if err != nil || json.Unmarshal(p, &e) != nil {
				t.Fatalf("read %s: %v", f, err)
			}
			got = append(got, e.Type)
		}
		slices.Sort(want)
		slices.Sort(got)
		if got = slices.Compact(got); !slices.Equal(got, want) {
			t.Errorf("%s: golden files for %v\nthe contract has    %v", dir, got, want)
		}
	}
}

func sendFrame(content string) string {
	return `{"type":"msg.send","id":"` + second + `","data":{"chat":{"kind":"direct","id":"` + friend + `"},"prev_id":null,"content":` + content + `}}`
}

func TestMessageLimits(t *testing.T) {
	t.Parallel()
	text := func(n int) string { return `{"text":{"text":"` + strings.Repeat("é", n) + `"}}` }
	media := func(kind, caption string, preview int) string {
		p, _ := json.Marshal(make([]byte, preview))
		return `{"media":{"file_id":"` + file + `","kind":"` + kind + `","caption":"` + caption + `","preview":` + string(p) + `}}`
	}
	mentions := func(n int) string {
		return `{"text":{"text":"a"},"mentions":[` + strings.TrimSuffix(strings.Repeat(`"`+friend+`",`, n), ",") + `]}`
	}
	reply := func(n int) string {
		return `{"text":{"text":"a"},"reply_to":{"message_id":"` + first + `","sender_id":"` + friend + `","snippet":"` + strings.Repeat("s", n) + `"}}`
	}
	gif := func(url string) string { return `{"gif":{"giphy_id":"g","url":"` + url + `"}}` }
	reaction := func(emoji string) string {
		return `{"reaction":{"target_id":"` + first + `","emoji":"` + emoji + `"}}`
	}
	for name, tt := range map[string]struct {
		frame string
		want  error
	}{
		"text at the limit":        {sendFrame(text(4096)), nil},
		"text too long":            {sendFrame(text(4097)), frame.ErrInvalid},
		"empty text":               {sendFrame(text(0)), frame.ErrInvalid},
		"caption at the limit":     {sendFrame(media("video", strings.Repeat("c", 1024), 0)), nil},
		"caption too long":         {sendFrame(media("video", strings.Repeat("c", 1025), 0)), frame.ErrInvalid},
		"preview at the limit":     {sendFrame(media("photo", "", 8<<10)), nil},
		"preview too large":        {sendFrame(media("photo", "", 8<<10+1)), frame.ErrInvalid},
		"unknown media":            {sendFrame(media("hologram", "", 0)), frame.ErrInvalid},
		"50 mentions":              {sendFrame(mentions(50)), nil},
		"51 mentions":              {sendFrame(mentions(51)), frame.ErrInvalid},
		"snippet at the limit":     {sendFrame(reply(200)), nil},
		"snippet too long":         {sendFrame(reply(201)), frame.ErrInvalid},
		"giphy":                    {sendFrame(gif("https://i.giphy.com/a.gif")), nil},
		"not giphy":                {sendFrame(gif("https://evilgiphy.com/a.gif")), frame.ErrInvalid},
		"giphy as user name":       {sendFrame(gif("https://giphy.com@evil.example/a.gif")), frame.ErrInvalid},
		"giphy without TLS":        {sendFrame(gif("http://giphy.com/a.gif")), frame.ErrInvalid},
		"reaction of 32 bytes":     {sendFrame(reaction(strings.Repeat("a", 32))), nil},
		"reaction of 33 bytes":     {sendFrame(reaction(strings.Repeat("a", 33))), frame.ErrInvalid},
		"reaction removed":         {sendFrame(reaction("")), nil},
		"two kinds":                {sendFrame(`{"text":{"text":"a"},"delete":{"target_id":"` + first + `"}}`), frame.ErrInvalid},
		"no kind":                  {sendFrame(`{"mentions":[]}`), frame.ErrInvalid},
		"target is not an id":      {sendFrame(`{"delete":{"target_id":"x"}}`), frame.ErrInvalid},
		"id is not a UUIDv7":       {strings.Replace(sendFrame(text(1)), second, file, 1), frame.ErrInvalid},
		"previous is not an id":    {strings.Replace(sendFrame(text(1)), "null", `"x"`, 1), frame.ErrInvalid},
		"no content":               {sendFrame("null"), frame.ErrUnreadable},
		"content is a number":      {sendFrame("7"), frame.ErrUnreadable},
		"unknown kind of chat":     {strings.Replace(sendFrame(text(1)), "direct", "channel", 1), frame.ErrUnreadable},
		"unknown field is ignored": {sendFrame(`{"text":{"text":"a","font":"x"},"color":1}`), nil},
	} {
		t.Run(name, func(t *testing.T) {
			in, err := frame.Decode([]byte(tt.frame))
			if err != nil {
				t.Fatal(err)
			}
			if _, err := in.Send(); !errors.Is(err, tt.want) {
				t.Errorf("error %v, want %v", err, tt.want)
			}
		})
	}
}

func TestIDsBecomeLowerCase(t *testing.T) {
	t.Parallel()
	in, err := frame.Decode([]byte(strings.ReplaceAll(sendFrame(`{"text":{"text":"a"}}`), "0000000000a2", "0000000000A2")))
	if err != nil {
		t.Fatal(err)
	}
	if got, err := in.Send(); err != nil || got.GetMessageId() != second {
		t.Errorf("message id %s, %v", got.GetMessageId(), err)
	}
}

func TestDecodeRefuses(t *testing.T) {
	t.Parallel()
	for _, bad := range []string{``, `null`, `[]`, `"x"`, `{}`, `{"type":""}`, `{"type":1}`, `{"type":"ping","id":5}`, `{"type":"ping"} x`} {
		if _, err := frame.Decode([]byte(bad)); !errors.Is(err, frame.ErrUnreadable) {
			t.Errorf("Decode(%s) = %v", bad, err)
		}
	}
}

func TestLargeLogBatchIsSplitInOrder(t *testing.T) {
	t.Parallel()
	big := strings.Repeat("\"", 4096) // twice as long in JSON
	var all []*chatv1.LogEntry
	for i := range 600 {
		e := message(&chatv1.Content{Kind: &chatv1.Content_Text{Text: &chatv1.Text{Text: big}}})
		e.Seq = int64(i + 1)
		all = append(all, e)
	}
	out, err := frame.Event(event(all))
	if err != nil {
		t.Fatal(err)
	}
	next := int64(1)
	for _, o := range out {
		if len(o.Body) > frame.MaxOut {
			t.Errorf("a frame has %d bytes", len(o.Body))
		}
		var f struct {
			Data struct{ Entries []struct{ Seq int64 } }
		}
		if err := json.Unmarshal(o.Body, &f); err != nil {
			t.Fatal(err)
		}
		if len(f.Data.Entries) > frame.MaxEntries {
			t.Errorf("a frame has %d entries", len(f.Data.Entries))
		}
		for _, e := range f.Data.Entries {
			if e.Seq != next {
				t.Fatalf("seq %d, want %d", e.Seq, next)
			}
			next++
		}
	}
	if next != 601 || len(out) < 10 {
		t.Errorf("%d entries in %d frames", next-1, len(out))
	}
}

func TestBadEvents(t *testing.T) {
	t.Parallel()
	for name, e := range map[string]*connectionv1.ServerEvent{
		"nothing":         nil,
		"empty":           {},
		"empty batch":     event([]*chatv1.LogEntry{}),
		"signal, no JSON": event(&connectionv1.CallSignal{Payload: []byte("v=0")}),
	} {
		if _, err := frame.Event(e); !errors.Is(err, frame.ErrInvalid) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func FuzzDecode(f *testing.F) {
	files, _ := filepath.Glob("testdata/in/*.json")
	for _, name := range files {
		p, err := os.ReadFile(name)
		if err != nil {
			f.Fatal(err)
		}
		f.Add(p)
	}
	f.Fuzz(func(t *testing.T, p []byte) {
		in, err := frame.Decode(p)
		if err != nil {
			return
		}
		// Nothing may panic, and what is accepted must be complete.
		_, _ = in.Hello()
		_, _ = in.AccessToken()
		_, _ = in.LogAck()
		_, _ = in.Open()
		_, _ = in.Chat()
		_, _, _ = in.Typing()
		_, _ = in.MarkRead()
		_, _ = in.DeleteChat()
		_, _ = in.StartCall()
		_, _, _ = in.DeclineCall()
		if req, err := in.Send(); err == nil {
			if req.GetContent().GetKind() == nil || req.GetChat() == nil || req.GetMessageId() == "" {
				t.Errorf("accepted without content, chat or id: %v", req)
			}
			if _, err := proto.Marshal(req); err != nil {
				t.Errorf("cannot be sent: %v", err)
			}
		}
		if id, payload, err := in.Signal(); err == nil {
			if _, err := frame.Event(event(&connectionv1.CallSignal{CallId: id, Payload: payload})); err != nil {
				t.Errorf("accepted signal cannot be delivered: %v", err)
			}
		}
	})
}

// A receipt that leaves out nothing looks as it always did: see the files in
// testdata. This one leaves out two times.
func TestExceptionsOfAReceipt(t *testing.T) {
	t.Parallel()
	out, err := frame.Event(event([]*chatv1.LogEntry{{Seq: 1, EntryId: second, Body: &chatv1.LogEntry_Receipts{Receipts: &chatv1.Receipts{Receipts: []*chatv1.Receipt{{
		Chat: &commonv1.ChatRef{Kind: commonv1.ChatKind_CHAT_KIND_DIRECT, Id: friend}, FromUserId: friend, Kind: chatv1.ReceiptKind_RECEIPT_KIND_DELIVERED,
		UpTo:   &commonv1.Position{SavedAtMs: 9, MessageId: first},
		Except: []*chatv1.TimeRange{{FirstMs: 2, LastMs: 3}, {FirstMs: 5, LastMs: 5}},
	}}}}}}))
	if err != nil || len(out) != 1 {
		t.Fatalf("%d frames, %v", len(out), err)
	}
	if want := `"up_to":{"saved_at_ms":9,"message_id":"` + first + `"},"except":[{"first_ms":2,"last_ms":3},{"first_ms":5,"last_ms":5}]}`; !strings.Contains(string(out[0].Body), want) {
		t.Errorf("frame %s", out[0].Body)
	}
}
