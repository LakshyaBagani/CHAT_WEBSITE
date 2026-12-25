package notification

import (
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
)

func id(n byte) uuid.UUID { return uuid.UUID{0: n, 15: n} }

func TestBuild(t *testing.T) {
	secret := logging.NewSecret
	direct, group := Chat{Direct, ChatID{id(1)}}, Chat{Group, ChatID{id(2)}}
	android := Phone{Device: DeviceID{id(9)}, Platform: Android, Token: secret("a-token")}
	iphone := Phone{Device: DeviceID{id(9)}, Platform: IOS, Token: secret("aa"), Voip: secret("bb")}
	hides, noVoip := android, iphone
	hides.HideText, noVoip.Voip = true, logging.Token{}
	names := Names{Sender: secret("Asha"), Group: secret("Trip")}
	base := Command{Event: EventID{id(8)}, Message: MessageID{id(3)}, Sender: UserID{id(1)}, Call: CallID{id(4)}, Preview: secret("hi"),
		UpTo: time.UnixMilli(77), Expires: time.UnixMilli(99), Video: true}
	one, two, three, four := id(1).String(), id(2).String(), id(3).String(), id(4).String()

	for name, tt := range map[string]struct {
		kind        CommandKind
		chat        Chat
		to          Phone
		names       Names
		preview     string // instead of hi
		want        PushKind
		title, body string
		token       string
		tag, thread string
		data        string
		refused     bool
	}{
		"direct": {kind: Message, chat: direct, to: android, names: names, want: Alert, title: "Asha", body: "hi", token: "a-token", tag: three, thread: "direct:" + one,
			data: "chat_id=" + one + " chat_kind=direct message_id=" + three + " sender_id=" + one + " type=message"},
		"group": {kind: Message, chat: group, to: iphone, names: names, want: Alert, title: "Trip", body: "Asha: hi", token: "aa", tag: three, thread: "group:" + two,
			data: "chat_id=" + two + " chat_kind=group message_id=" + three + " sender_id=" + one + " type=message"},
		"no names": {kind: Message, chat: group, to: android, want: Alert, title: "Chat App", body: "hi", token: "a-token", tag: three, thread: "group:" + two,
			data: "chat_id=" + two + " chat_kind=group message_id=" + three + " sender_id=" + one + " type=message"},
		"hidden text": {kind: Message, chat: group, to: hides, names: names, want: Alert, title: "Trip", body: "New message", token: "a-token", tag: three, thread: "group:" + two,
			data: "chat_id=" + two + " chat_kind=group message_id=" + three + " sender_id=" + one + " type=message"},
		"long text": {kind: Message, chat: direct, to: android, names: names, preview: strings.Repeat("é", 300), want: Alert, title: "Asha", body: strings.Repeat("é", 200),
			token: "a-token", tag: three, thread: "direct:" + one,
			data: "chat_id=" + one + " chat_kind=direct message_id=" + three + " sender_id=" + one + " type=message"},
		"retract": {kind: Retract, chat: direct, to: android, want: Silent, token: "a-token",
			data: "chat_id=" + one + " chat_kind=direct message_id=" + three + " type=retract"},
		"dismiss": {kind: Dismiss, chat: direct, to: iphone, want: Silent, token: "aa",
			data: "chat_id=" + one + " chat_kind=direct type=dismiss up_to_ms=77"},
		"missed call": {kind: MissedCall, chat: direct, to: iphone, names: names, want: Alert, title: "Asha", body: "Missed video call", token: "aa", tag: four, thread: "direct:" + one,
			data: "call_id=" + four + " chat_id=" + one + " chat_kind=direct sender_id=" + one + " type=missed_call video=true"},
		"ring android": {kind: RingCall, chat: direct, to: android, want: Ring, token: "a-token",
			data: "call_id=" + four + " chat_id=" + one + " chat_kind=direct sender_id=" + one + " type=ring video=true"},
		"ring iphone": {kind: RingCall, chat: direct, to: iphone, want: Ring, token: "bb",
			data: "call_id=" + four + " chat_id=" + one + " chat_kind=direct sender_id=" + one + " type=ring video=true"},
		"ring without a token for calls": {kind: RingCall, to: noVoip, refused: true},
		"stop ring android":              {kind: StopRing, to: android, want: Ring, token: "a-token", data: "call_id=" + four + " type=stop_ring"},
		"stop ring iphone":               {kind: StopRing, to: iphone, want: Silent, token: "aa", data: "call_id=" + four + " type=stop_ring"},
	} {
		t.Run(name, func(t *testing.T) {
			c := base
			c.Kind, c.Chat = tt.kind, tt.chat
			if tt.preview != "" {
				c.Preview = secret(tt.preview)
			}
			p, ok := build(c, tt.to, tt.names)
			if ok == tt.refused {
				t.Fatalf("ok = %v", ok)
			}
			if tt.refused {
				return
			}
			var data []string
			for _, key := range []string{"call_id", "chat_id", "chat_kind", "message_id", "sender_id", "type", "up_to_ms", "video"} {
				if v, has := p.Data[key]; has {
					data = append(data, key+"="+v)
					delete(p.Data, key)
				}
			}
			if len(p.Data) != 0 {
				t.Errorf("more data than the design allows: %v", p.Data)
			}
			got := []string{string(p.Kind), p.Title.Reveal(), p.Body.Reveal(), p.Token.Reveal(), p.Tag, p.Thread, strings.Join(data, " ")}
			want := []string{string(tt.want), tt.title, tt.body, tt.token, tt.tag, tt.thread, tt.data}
			for i := range want {
				if got[i] != want[i] {
					t.Errorf("got %q, want %q", got[i], want[i])
				}
			}
			if !p.Expires.Equal(c.Expires) {
				t.Errorf("expires %v", p.Expires)
			}
		})
	}
}
