package app

import (
	"cmp"
	"encoding/json"
)

// Kinds of chats.
const (
	DirectChat = "direct"
	GroupChat  = "group"
)

// Chat names a chat from this device's side: the other person or the group.
type Chat struct {
	Kind string `json:"kind"`
	ID   string `json:"id"`
}

// Direct is the chat with one person.
func Direct(user string) Chat { return Chat{DirectChat, user} }

// Group is the chat of a group.
func Group(id string) Chat { return Chat{GroupChat, id} }

// Position is a place in a chat.
type Position struct {
	SavedAtMS int64  `json:"saved_at_ms"`
	MessageID string `json:"message_id"`
}

// Compare orders by time, then by the id as text.
func (p Position) Compare(q Position) int {
	return cmp.Or(cmp.Compare(p.SavedAtMS, q.SavedAtMS), cmp.Compare(p.MessageID, q.MessageID))
}

// Frame is one WebSocket message.
type Frame struct {
	Type string          `json:"type"`
	ID   string          `json:"id,omitempty"`
	Data json.RawMessage `json:"data,omitempty"`
}

// Content is what a message holds: exactly one of the first six.
type Content struct {
	Text      *Text     `json:"text,omitempty"`
	Media     *Media    `json:"media,omitempty"`
	Gif       *Gif      `json:"gif,omitempty"`
	Edit      *Edit     `json:"edit,omitempty"`
	Delete    *Delete   `json:"delete,omitempty"`
	Reaction  *Reaction `json:"reaction,omitempty"`
	ReplyTo   *Reply    `json:"reply_to,omitempty"`
	Mentions  []string  `json:"mentions,omitempty"`
	Forwarded bool      `json:"forwarded,omitempty"`
}

// Text is a text message.
type Text struct {
	Text string `json:"text"`
}

// Media is a file that was uploaded before.
type Media struct {
	FileID     string `json:"file_id"`
	Kind       string `json:"kind"`
	Key        []byte `json:"key"`
	SHA256     []byte `json:"sha256"`
	SizeBytes  int64  `json:"size_bytes"`
	MimeType   string `json:"mime_type"`
	FileName   string `json:"file_name"`
	Preview    []byte `json:"preview"`
	Width      int32  `json:"width"`
	Height     int32  `json:"height"`
	DurationMS int32  `json:"duration_ms"`
	Caption    string `json:"caption"`
}

// Gif is a picture from GIPHY.
type Gif struct {
	GiphyID string `json:"giphy_id"`
	URL     string `json:"url"`
	Width   int32  `json:"width"`
	Height  int32  `json:"height"`
}

// Edit replaces the text of a message.
type Edit struct {
	TargetID string   `json:"target_id"`
	Text     string   `json:"text"`
	Mentions []string `json:"mentions,omitempty"`
}

// Delete takes a message back for everyone. The server adds the last three.
type Delete struct {
	TargetID        string `json:"target_id"`
	TargetSenderID  string `json:"target_sender_id,omitempty"`
	TargetSavedAtMS int64  `json:"target_saved_at_ms,omitempty"`
	ByAdmin         bool   `json:"by_admin,omitempty"`
}

// Reaction is an emoji on a message; empty removes it.
type Reaction struct {
	TargetID string `json:"target_id"`
	Emoji    string `json:"emoji"`
}

// Reply is the message that is answered.
type Reply struct {
	MessageID string `json:"message_id"`
	SenderID  string `json:"sender_id"`
	Snippet   string `json:"snippet"`
}

// Say is a text message.
func Say(text string) Content { return Content{Text: &Text{text}} }

// Entry is one line of the log.
type Entry struct {
	Seq            int64           `json:"seq"`
	EntryID        string          `json:"entry_id"`
	Own            bool            `json:"own"`
	Message        *LogMessage     `json:"message"`
	Receipts       []Receipt       `json:"receipts"`
	ReadSync       *ReadSync       `json:"read_sync"`
	ChatDeleted    *ChatDeleted    `json:"chat_deleted"`
	GroupEvent     *GroupEvent     `json:"group_event"`
	AccountChanged *AccountChanged `json:"account_changed"`
	MissedCall     *MissedCall     `json:"missed_call"`
	ChatSettings   *ChatSettings   `json:"chat_settings"`
}

// LogMessage is a message as the server sends it.
type LogMessage struct {
	MessageID      string   `json:"message_id"`
	Chat           Chat     `json:"chat"`
	SenderID       string   `json:"sender_id"`
	SenderDeviceID string   `json:"sender_device_id"`
	PrevID         *string  `json:"prev_id"`
	SavedAtMS      int64    `json:"saved_at_ms"`
	Content        *Content `json:"content"`
}

func (m *LogMessage) position() Position { return Position{m.SavedAtMS, m.MessageID} }

// Kinds of ticks.
const (
	Delivered = "delivered"
	Read      = "read"
)

// Receipt says how far someone has received or read the chat.
type Receipt struct {
	Chat       Chat     `json:"chat"`
	FromUserID string   `json:"from_user_id"`
	Kind       string   `json:"kind"`
	UpTo       Position `json:"up_to"`
}

// ReadUpTo is how far the messages of one sender were read.
type ReadUpTo struct {
	SenderID string   `json:"sender_id"`
	UpTo     Position `json:"up_to"`
}

// ReadSync says what another device of the user has read.
type ReadSync struct {
	Chat Chat       `json:"chat"`
	Read []ReadUpTo `json:"read"`
}

// ChatDeleted says that the user deleted their copy of a chat.
type ChatDeleted struct {
	Chat   Chat  `json:"chat"`
	UpToMS int64 `json:"up_to_ms"`
}

// GroupEvent is a change of a group.
type GroupEvent struct {
	GroupID string `json:"group_id"`
	Version int64  `json:"version"`
	ActorID string `json:"actor_id"`
	Change  struct {
		Created *struct {
			Name      string   `json:"name"`
			MemberIDs []string `json:"member_ids"`
		} `json:"created"`
		MembersAdded *struct {
			UserIDs []string `json:"user_ids"`
		} `json:"members_added"`
		MembersRemoved *struct {
			UserIDs []string `json:"user_ids"`
			Left    bool     `json:"left"`
		} `json:"members_removed"`
		RoleChanged *struct {
			UserID string `json:"user_id"`
			Role   string `json:"role"`
		} `json:"role_changed"`
		InfoChanged *struct {
			Name        string `json:"name"`
			Description string `json:"description"`
		} `json:"info_changed"`
		PolicyChanged *struct {
			SendPolicy string `json:"send_policy"`
		} `json:"policy_changed"`
	} `json:"change"`
}

// AccountChanged tells the app what to load again.
type AccountChanged struct {
	Area string `json:"area"`
}

// MissedCall is the entry of a call in the chat.
type MissedCall struct {
	CallID      string `json:"call_id"`
	Chat        Chat   `json:"chat"`
	CallerID    string `json:"caller_id"`
	Video       bool   `json:"video"`
	StartedAtMS int64  `json:"started_at_ms"`
}

// ChatSettings is the mute of a chat.
type ChatSettings struct {
	Chat         Chat  `json:"chat"`
	MutedUntilMS int64 `json:"muted_until_ms"`
}
