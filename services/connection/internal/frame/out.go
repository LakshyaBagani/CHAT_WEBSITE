package frame

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"google.golang.org/protobuf/reflect/protoreflect"

	callv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/call/v1"
	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	connectionv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/connection/v1"
	groupv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/group/v1"
)

// Code is the "code" of an error frame.
type Code string

const (
	RateLimited Code = "rate_limited"
	Unavailable Code = "unavailable"
	Busy        Code = "busy"
	BadRequest  Code = "bad_request"
	Forbidden   Code = "forbidden"
	NotFound    Code = "not_found"
)

var errorTexts = map[Code]string{
	RateLimited: "Too many messages.",
	Unavailable: "Try again.",
	Busy:        "Too much at once. Try again.",
	BadRequest:  "The frame cannot be read.",
	Forbidden:   "Not allowed.",
	NotFound:    "Not found.",
}

// NewWelcome answers "hello".
func NewWelcome(id, connID string, now time.Time) Out {
	return build(Welcome, id, struct {
		ConnID       string `json:"conn_id"`
		ServerTimeMs int64  `json:"server_time_ms"`
	}{connID, now.UnixMilli()})
}

// NewPong answers "ping".
func NewPong(id string) Out { return build(Pong, id, nil) }

// NewOK says that the frame was handled.
func NewOK(id string) Out { return build(OK, id, nil) }

// NewError says that the frame was not handled. retryAfter is used only with
// RateLimited.
func NewError(id string, code Code, retryAfter time.Duration) Out {
	return build(Error, id, struct {
		Code         Code   `json:"code"`
		Message      string `json:"message"`
		Retry        bool   `json:"retry"`
		RetryAfterMs int64  `json:"retry_after_ms"`
	}{
		code, errorTexts[code],
		code == RateLimited || code == Unavailable || code == Busy,
		int64((retryAfter + time.Millisecond - 1) / time.Millisecond),
	})
}

// NewSendResult answers "msg.send".
func NewSendResult(id string, r *chatv1.SendResponse) Out {
	switch r.GetResult() {
	case chatv1.SendResult_SEND_RESULT_SAVED, chatv1.SendResult_SEND_RESULT_DUPLICATE:
		return build(MsgAck, id, struct {
			SavedAtMs int64 `json:"saved_at_ms"`
			Duplicate bool  `json:"duplicate"`
		}{r.GetSavedAtMs(), r.GetResult() == chatv1.SendResult_SEND_RESULT_DUPLICATE})
	case chatv1.SendResult_SEND_RESULT_UNSPECIFIED:
		return NewError(id, Unavailable, 0) // no answer that can be trusted
	}
	return build(MsgReject, id, struct {
		Reason string  `json:"reason"`
		LastID *string `json:"last_id"`
	}{word(r.GetResult(), "SEND_RESULT_"), nullable(r.GetLastId())})
}

type presenceJSON struct {
	UserID     string `json:"user_id"`
	Online     bool   `json:"online"`
	LastSeenMs int64  `json:"last_seen_ms"`
}

func presenceOf(p *connectionv1.PresenceUpdate) *presenceJSON {
	if p == nil {
		return nil
	}
	return &presenceJSON{p.GetUserId(), p.GetOnline(), p.GetLastSeenMs()}
}

// NewPresenceWatching answers "presence.watch".
func NewPresenceWatching(id string, allowed bool, current *connectionv1.PresenceUpdate) Out {
	return build(PresenceWatching, id, struct {
		Allowed bool          `json:"allowed"`
		Current *presenceJSON `json:"current"`
	}{allowed, presenceOf(current)})
}

type accessJSON struct {
	ICE     *iceJSON     `json:"ice,omitempty"`
	LiveKit *liveKitJSON `json:"livekit,omitempty"`
}

type iceJSON struct {
	Servers     []iceServerJSON `json:"servers"`
	ExpiresAtMs int64           `json:"expires_at_ms"`
}

type iceServerJSON struct {
	URLs       []string `json:"urls"`
	Username   string   `json:"username"`
	Credential string   `json:"credential"`
}

type liveKitJSON struct {
	URL   string `json:"url"`
	Token string `json:"token"`
}

func accessOf(a *callv1.Access) *accessJSON {
	if ice := a.GetIce(); ice != nil {
		servers := make([]iceServerJSON, 0, len(ice.GetServers()))
		for _, s := range ice.GetServers() {
			servers = append(servers, iceServerJSON{list(s.GetUrls()), s.GetUsername(), s.GetCredential()})
		}
		return &accessJSON{ICE: &iceJSON{servers, ice.GetExpiresAtMs()}}
	}
	if lk := a.GetLivekit(); lk != nil {
		return &accessJSON{LiveKit: &liveKitJSON{lk.GetUrl(), lk.GetToken()}}
	}
	return nil
}

// NewCallStarted answers "call.start".
func NewCallStarted(id string, r *callv1.StartResponse) Out {
	return build(CallStarted, id, struct {
		Result      string      `json:"result"`
		CallID      string      `json:"call_id"`
		Access      *accessJSON `json:"access"`
		RingUntilMs int64       `json:"ring_until_ms"`
	}{word(r.GetResult(), "CALL_RESULT_"), r.GetCallId(), accessOf(r.GetAccess()), r.GetRingUntilMs()})
}

// NewCallJoined answers "call.accept" and "call.join". peer is nil in a group.
func NewCallJoined(id string, result callv1.CallResult, access *callv1.Access, peer *callv1.Device) Out {
	type peerJSON struct {
		UserID   string `json:"user_id"`
		DeviceID string `json:"device_id"`
	}
	var other *peerJSON
	if peer != nil {
		other = &peerJSON{peer.GetUserId(), peer.GetDeviceId()}
	}
	return build(CallJoined, id, struct {
		Result string      `json:"result"`
		Access *accessJSON `json:"access"`
		Peer   *peerJSON   `json:"peer"`
	}{word(result, "CALL_RESULT_"), accessOf(access), other})
}

// Event converts an event of another service. It is one frame, except for a log
// batch that is too large for one.
func Event(e *connectionv1.ServerEvent) ([]Out, error) {
	one := func(t Type, data any) ([]Out, error) { return []Out{build(t, "", data)}, nil }
	switch e := e.GetEvent().(type) {
	case *connectionv1.ServerEvent_LogBatch:
		return logBatches(e.LogBatch.GetEntries())
	case *connectionv1.ServerEvent_Presence:
		return one(PresenceUpdate, presenceOf(e.Presence))
	case *connectionv1.ServerEvent_Typing:
		return one(TypingUpdate, struct {
			Chat   *chatJSON `json:"chat"`
			UserID string    `json:"user_id"`
			Kind   string    `json:"kind"`
		}{chatOf(e.Typing.GetChat()), e.Typing.GetUserId(), word(e.Typing.GetKind(), "TYPING_KIND_")})
	case *connectionv1.ServerEvent_CallIncoming:
		c := e.CallIncoming
		return one(CallIncoming, struct {
			CallID      string    `json:"call_id"`
			Chat        *chatJSON `json:"chat"`
			CallerID    string    `json:"caller_id"`
			Video       bool      `json:"video"`
			ExpiresAtMs int64     `json:"expires_at_ms"`
		}{c.GetCallId(), chatOf(c.GetChat()), c.GetCallerId(), c.GetVideo(), c.GetExpiresAtMs()})
	case *connectionv1.ServerEvent_CallRinging:
		return one(CallRinging, struct {
			CallID string `json:"call_id"`
			UserID string `json:"user_id"`
		}{e.CallRinging.GetCallId(), e.CallRinging.GetUserId()})
	case *connectionv1.ServerEvent_CallAccepted:
		return one(CallAccepted, struct {
			CallID   string `json:"call_id"`
			UserID   string `json:"user_id"`
			DeviceID string `json:"device_id"`
		}{e.CallAccepted.GetCallId(), e.CallAccepted.GetUserId(), e.CallAccepted.GetDeviceId()})
	case *connectionv1.ServerEvent_CallStopped:
		return one(CallStopped, struct {
			CallID string `json:"call_id"`
			Reason string `json:"reason"`
		}{e.CallStopped.GetCallId(), word(e.CallStopped.GetReason(), "CALL_STOP_REASON_")})
	case *connectionv1.ServerEvent_CallSignal:
		s := e.CallSignal
		if !json.Valid(s.GetPayload()) {
			return nil, fmt.Errorf("%w: the payload of a call signal is not JSON", ErrInvalid)
		}
		return one(CallSignal, struct {
			CallID       string          `json:"call_id"`
			FromUserID   string          `json:"from_user_id"`
			FromDeviceID string          `json:"from_device_id"`
			Payload      json.RawMessage `json:"payload"`
		}{s.GetCallId(), s.GetFromUserId(), s.GetFromDeviceId(), s.GetPayload()})
	case *connectionv1.ServerEvent_CallAvailable:
		c := e.CallAvailable
		return one(CallAvailable, struct {
			CallID   string `json:"call_id"`
			GroupID  string `json:"group_id"`
			CallerID string `json:"caller_id"`
			Video    bool   `json:"video"`
			Active   bool   `json:"active"`
		}{c.GetCallId(), c.GetGroupId(), c.GetCallerId(), c.GetVideo(), c.GetActive()})
	case *connectionv1.ServerEvent_Transfer:
		return one(TransferUpdate, struct {
			TransferID string `json:"transfer_id"`
			State      string `json:"state"`
			Part       int32  `json:"part"`
		}{e.Transfer.GetTransferId(), word(e.Transfer.GetState(), "TRANSFER_STATE_"), e.Transfer.GetPart()})
	case *connectionv1.ServerEvent_MediaRequested:
		m := e.MediaRequested
		return one(MediaRequested, struct {
			RequestID string `json:"request_id"`
			FileID    string `json:"file_id"`
			MessageID string `json:"message_id"`
		}{m.GetRequestId(), m.GetFileId(), m.GetMessageId()})
	case *connectionv1.ServerEvent_MediaReady:
		return one(MediaReady, struct {
			RequestID string `json:"request_id"`
			FileID    string `json:"file_id"`
		}{e.MediaReady.GetRequestId(), e.MediaReady.GetFileId()})
	}
	return nil, fmt.Errorf("%w: unknown kind of event", ErrInvalid)
}

// logBatches fills frames up to the limits of the contract, in order.
func logBatches(entries []*chatv1.LogEntry) ([]Out, error) {
	if len(entries) == 0 {
		return nil, fmt.Errorf("%w: a log batch without entries", ErrInvalid)
	}
	const wrapping = 100 // more than the frame has around its entries
	var frames []Out
	var batch []json.RawMessage
	size := wrapping
	flush := func() {
		if len(batch) > 0 {
			frames = append(frames, build(LogBatch, "", struct {
				Entries []json.RawMessage `json:"entries"`
			}{batch}))
		}
		batch, size = nil, wrapping
	}
	for _, e := range entries {
		body, err := marshal(entryOf(e))
		if err != nil {
			return nil, fmt.Errorf("%w: a log entry cannot be encoded", ErrInvalid)
		}
		if len(batch) == MaxEntries || size+len(body)+1 > MaxOut {
			flush()
		}
		batch = append(batch, body)
		size += len(body) + 1
	}
	flush()
	return frames, nil
}

type entryJSON struct {
	Seq            int64            `json:"seq"`
	EntryID        string           `json:"entry_id"`
	Own            bool             `json:"own"`
	Message        *messageJSON     `json:"message,omitempty"`
	Receipts       *[]receiptJSON   `json:"receipts,omitempty"`
	ReadSync       *readSyncJSON    `json:"read_sync,omitempty"`
	ChatDeleted    *chatDeletedJSON `json:"chat_deleted,omitempty"`
	GroupEvent     *groupEventJSON  `json:"group_event,omitempty"`
	AccountChanged *accountJSON     `json:"account_changed,omitempty"`
	MissedCall     *missedCallJSON  `json:"missed_call,omitempty"`
	ChatSettings   *settingsJSON    `json:"chat_settings,omitempty"`
}

type messageJSON struct {
	MessageID      string       `json:"message_id"`
	Chat           *chatJSON    `json:"chat"`
	SenderID       string       `json:"sender_id"`
	SenderDeviceID string       `json:"sender_device_id"`
	PrevID         *string      `json:"prev_id"`
	SavedAtMs      int64        `json:"saved_at_ms"`
	Content        *contentJSON `json:"content,omitempty"`
}

type receiptJSON struct {
	Chat       *chatJSON     `json:"chat"`
	FromUserID string        `json:"from_user_id"`
	Kind       string        `json:"kind"`
	UpTo       *positionJSON `json:"up_to"`
	Except     []rangeJSON   `json:"except,omitempty"`
}

type rangeJSON struct {
	FirstMs int64 `json:"first_ms"`
	LastMs  int64 `json:"last_ms"`
}

type readSyncJSON struct {
	Chat *chatJSON  `json:"chat"`
	Read []readJSON `json:"read"`
}

type chatDeletedJSON struct {
	Chat   *chatJSON `json:"chat"`
	UpToMs int64     `json:"up_to_ms"`
}

type accountJSON struct {
	Area string `json:"area"`
}

type missedCallJSON struct {
	CallID      string    `json:"call_id"`
	Chat        *chatJSON `json:"chat"`
	CallerID    string    `json:"caller_id"`
	Video       bool      `json:"video"`
	StartedAtMs int64     `json:"started_at_ms"`
}

type settingsJSON struct {
	Chat         *chatJSON `json:"chat"`
	MutedUntilMs int64     `json:"muted_until_ms"`
}

type groupEventJSON struct {
	GroupID string          `json:"group_id"`
	Version int64           `json:"version"`
	ActorID string          `json:"actor_id"`
	Change  groupChangeJSON `json:"change"`
}

type groupChangeJSON struct {
	Created        *groupCreatedJSON   `json:"created,omitempty"`
	MembersAdded   *membersAddedJSON   `json:"members_added,omitempty"`
	MembersRemoved *membersRemovedJSON `json:"members_removed,omitempty"`
	RoleChanged    *roleChangedJSON    `json:"role_changed,omitempty"`
	InfoChanged    *infoChangedJSON    `json:"info_changed,omitempty"`
	PolicyChanged  *policyChangedJSON  `json:"policy_changed,omitempty"`
}

type groupCreatedJSON struct {
	Name      string   `json:"name"`
	MemberIDs []string `json:"member_ids"`
}

type membersAddedJSON struct {
	UserIDs []string `json:"user_ids"`
}

type membersRemovedJSON struct {
	UserIDs []string `json:"user_ids"`
	Left    bool     `json:"left"`
}

type roleChangedJSON struct {
	UserID string `json:"user_id"`
	Role   string `json:"role"`
}

type infoChangedJSON struct {
	Name        string `json:"name"`
	Description string `json:"description"`
}

type policyChangedJSON struct {
	SendPolicy       string `json:"send_policy"`
	EditInfoPolicy   string `json:"edit_info_policy"`
	AddMembersPolicy string `json:"add_members_policy"`
}

// entryOf keeps an entry of an unknown kind as a bare number: the app must
// still confirm it.
func entryOf(e *chatv1.LogEntry) entryJSON {
	out := entryJSON{Seq: e.GetSeq(), EntryID: e.GetEntryId(), Own: e.GetOwn()}
	switch b := e.GetBody().(type) {
	case *chatv1.LogEntry_Message:
		m := b.Message
		out.Message = &messageJSON{
			MessageID: m.GetMessageId(), Chat: chatOf(m.GetChat()),
			SenderID: m.GetSenderId(), SenderDeviceID: m.GetSenderDeviceId(),
			PrevID: nullable(m.GetPrevId()), SavedAtMs: m.GetSavedAtMs(), Content: contentOf(m.GetContent()),
		}
	case *chatv1.LogEntry_Receipts:
		receipts := make([]receiptJSON, 0, len(b.Receipts.GetReceipts()))
		for _, r := range b.Receipts.GetReceipts() {
			var except []rangeJSON
			for _, x := range r.GetExcept() {
				except = append(except, rangeJSON{x.GetFirstMs(), x.GetLastMs()})
			}
			receipts = append(receipts, receiptJSON{
				chatOf(r.GetChat()), r.GetFromUserId(), word(r.GetKind(), "RECEIPT_KIND_"), positionOf(r.GetUpTo()), except,
			})
		}
		out.Receipts = &receipts
	case *chatv1.LogEntry_ReadSync:
		read := make([]readJSON, 0, len(b.ReadSync.GetRead()))
		for _, r := range b.ReadSync.GetRead() {
			read = append(read, readJSON{r.GetSenderId(), positionOf(r.GetUpTo())})
		}
		out.ReadSync = &readSyncJSON{chatOf(b.ReadSync.GetChat()), read}
	case *chatv1.LogEntry_ChatDeleted:
		out.ChatDeleted = &chatDeletedJSON{chatOf(b.ChatDeleted.GetChat()), b.ChatDeleted.GetUpToMs()}
	case *chatv1.LogEntry_GroupEvent:
		g := b.GroupEvent
		out.GroupEvent = &groupEventJSON{g.GetGroupId(), g.GetMeta().GetVersion(), g.GetActorId(), groupChangeOf(g)}
	case *chatv1.LogEntry_AccountChanged:
		out.AccountChanged = &accountJSON{word(b.AccountChanged.GetArea(), "ACCOUNT_AREA_")}
	case *chatv1.LogEntry_MissedCall:
		c := b.MissedCall
		out.MissedCall = &missedCallJSON{c.GetCallId(), chatOf(c.GetChat()), c.GetCallerId(), c.GetVideo(), c.GetStartedAtMs()}
	case *chatv1.LogEntry_ChatSettings:
		out.ChatSettings = &settingsJSON{chatOf(b.ChatSettings.GetChat()), b.ChatSettings.GetMutedUntilMs()}
	}
	return out
}

func groupChangeOf(g *groupv1.GroupEvent) groupChangeJSON {
	switch c := g.GetChange().(type) {
	case *groupv1.GroupEvent_Created:
		return groupChangeJSON{Created: &groupCreatedJSON{c.Created.GetName(), list(c.Created.GetMemberIds())}}
	case *groupv1.GroupEvent_MembersAdded:
		return groupChangeJSON{MembersAdded: &membersAddedJSON{list(c.MembersAdded.GetUserIds())}}
	case *groupv1.GroupEvent_MembersRemoved:
		return groupChangeJSON{MembersRemoved: &membersRemovedJSON{list(c.MembersRemoved.GetUserIds()), c.MembersRemoved.GetLeft()}}
	case *groupv1.GroupEvent_RoleChanged:
		return groupChangeJSON{RoleChanged: &roleChangedJSON{c.RoleChanged.GetUserId(), word(c.RoleChanged.GetRole(), "ROLE_")}}
	case *groupv1.GroupEvent_InfoChanged:
		return groupChangeJSON{InfoChanged: &infoChangedJSON{c.InfoChanged.GetName(), c.InfoChanged.GetDescription()}}
	case *groupv1.GroupEvent_PolicyChanged:
		p := c.PolicyChanged
		return groupChangeJSON{PolicyChanged: &policyChangedJSON{
			policyWord(p.GetSendPolicy()), policyWord(p.GetEditInfoPolicy()), policyWord(p.GetAddMembersPolicy()),
		}}
	}
	return groupChangeJSON{}
}

// policyWord uses the words of the HTTP contract: "all" and "admins".
func policyWord(p groupv1.Policy) string {
	if p == groupv1.Policy_POLICY_ALL_MEMBERS {
		return "all"
	}
	return word(p, "POLICY_")
}

func contentOf(c *chatv1.Content) *contentJSON {
	if c == nil {
		return nil
	}
	out := &contentJSON{}
	switch k := c.GetKind().(type) {
	case *chatv1.Content_Text:
		out.Text = &textJSON{k.Text.GetText()}
	case *chatv1.Content_Media:
		m := k.Media
		out.Media = &mediaJSON{
			FileID: m.GetFileId(), Kind: word(m.GetKind(), "MEDIA_KIND_"), Key: m.GetKey(), SHA256: m.GetSha256(),
			SizeBytes: m.GetSizeBytes(), MimeType: m.GetMimeType(), FileName: m.GetFileName(), Preview: m.GetPreview(),
			Width: m.GetWidth(), Height: m.GetHeight(), DurationMs: m.GetDurationMs(), Caption: m.GetCaption(),
		}
	case *chatv1.Content_Gif:
		out.Gif = &gifJSON{k.Gif.GetGiphyId(), k.Gif.GetUrl(), k.Gif.GetWidth(), k.Gif.GetHeight()}
	case *chatv1.Content_Edit:
		out.Edit = &editJSON{k.Edit.GetTargetId(), k.Edit.GetText(), list(k.Edit.GetMentions())}
		return out
	case *chatv1.Content_Delete:
		d := k.Delete
		out.Delete = &deleteJSON{d.GetTargetId(), d.GetTargetSenderId(), d.GetTargetSavedAtMs(), d.GetByAdmin()}
		return out
	case *chatv1.Content_Reaction:
		out.Reaction = &reactionJSON{k.Reaction.GetTargetId(), k.Reaction.GetEmoji()}
		return out
	default:
		return out
	}
	mentions, forwarded := list(c.GetMentions()), c.GetForwarded()
	out.Mentions, out.Forwarded = &mentions, &forwarded
	if r := c.GetReplyTo(); r != nil {
		out.ReplyTo = &replyJSON{r.GetMessageId(), r.GetSenderId(), r.GetSnippet()}
	}
	return out
}

func chatOf(c *commonv1.ChatRef) *chatJSON {
	if c == nil {
		return nil
	}
	return &chatJSON{Kind: word(c.GetKind(), "CHAT_KIND_"), ID: c.GetId()}
}

func positionOf(p *commonv1.Position) *positionJSON {
	if p == nil {
		return nil
	}
	return &positionJSON{p.GetSavedAtMs(), p.GetMessageId()}
}

// word turns an enum value into the lower-case word of the contract. A value
// that this server does not know becomes "unknown", which apps ignore.
func word(e protoreflect.Enum, prefix string) string {
	v := e.Descriptor().Values().ByNumber(e.Number())
	if v == nil || e.Number() == 0 {
		return "unknown"
	}
	return strings.ToLower(strings.TrimPrefix(string(v.Name()), prefix))
}

func nullable(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

// list returns an empty list instead of null.
func list(s []string) []string {
	if s == nil {
		return []string{}
	}
	return s
}
