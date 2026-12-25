package frame

import (
	"encoding/json"
	"net/url"
	"strings"
	"unicode/utf8"

	"github.com/google/uuid"

	callv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/call/v1"
	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	connectionv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/connection/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
)

// Limits of the contract.
const (
	maxText     = 4096
	maxCaption  = 1024
	maxSnippet  = 200
	maxPreview  = 8 << 10
	maxMentions = 50
	maxEmoji    = 32
	maxReads    = 100
	maxSignal   = 32 << 10
)

// HelloData is the data of "hello".
type HelloData struct {
	SavedSeq int64
	AppOpen  bool
}

func (in In) read(dst any) error {
	if len(in.Data) == 0 || json.Unmarshal(in.Data, dst) != nil {
		return ErrUnreadable
	}
	return nil
}

// Hello reads "hello".
func (in In) Hello() (HelloData, error) {
	var d struct {
		SavedSeq int64 `json:"saved_seq"`
		AppOpen  bool  `json:"app_open"`
	}
	if err := in.read(&d); err != nil {
		return HelloData{}, err
	}
	if d.SavedSeq < 0 {
		return HelloData{}, ErrUnreadable
	}
	return HelloData(d), nil
}

// AccessToken reads "auth.refresh".
func (in In) AccessToken() (logging.Token, error) {
	var d struct {
		Token logging.Token `json:"access_token"`
	}
	if err := in.read(&d); err != nil {
		return logging.Token{}, err
	}
	if d.Token.IsZero() {
		return logging.Token{}, ErrUnreadable
	}
	return d.Token, nil
}

// LogAck reads "log.ack".
func (in In) LogAck() (seq int64, err error) {
	var d struct {
		Seq int64 `json:"seq"`
	}
	if err := in.read(&d); err != nil {
		return 0, err
	}
	if d.Seq < 1 {
		return 0, ErrUnreadable
	}
	return d.Seq, nil
}

// Open reads "app.state".
func (in In) Open() (bool, error) {
	var d struct {
		Open *bool `json:"open"`
	}
	if err := in.read(&d); err != nil {
		return false, err
	}
	if d.Open == nil {
		return false, ErrUnreadable
	}
	return *d.Open, nil
}

type chatJSON struct {
	Kind string `json:"kind"`
	ID   string `json:"id"`
}

func (c *chatJSON) proto() (*commonv1.ChatRef, error) {
	if c == nil {
		return nil, ErrUnreadable
	}
	id, ok := cleanID(c.ID)
	if !ok {
		return nil, ErrUnreadable
	}
	switch c.Kind {
	case "direct":
		return &commonv1.ChatRef{Kind: commonv1.ChatKind_CHAT_KIND_DIRECT, Id: id}, nil
	case "group":
		return &commonv1.ChatRef{Kind: commonv1.ChatKind_CHAT_KIND_GROUP, Id: id}, nil
	}
	return nil, ErrUnreadable
}

// cleanID accepts only the usual text form of a UUID and returns it in lower case.
func cleanID(s string) (string, bool) {
	if len(s) != 36 {
		return "", false
	}
	id, err := uuid.Parse(s)
	return id.String(), err == nil
}

// Chat reads "presence.watch".
func (in In) Chat() (*commonv1.ChatRef, error) {
	var d struct {
		Chat *chatJSON `json:"chat"`
	}
	if err := in.read(&d); err != nil {
		return nil, err
	}
	return d.Chat.proto()
}

// Typing reads "typing".
func (in In) Typing() (*commonv1.ChatRef, connectionv1.TypingKind, error) {
	var d struct {
		Chat *chatJSON `json:"chat"`
		Kind string    `json:"kind"`
	}
	if err := in.read(&d); err != nil {
		return nil, 0, err
	}
	kinds := map[string]connectionv1.TypingKind{
		"text":    connectionv1.TypingKind_TYPING_KIND_TEXT,
		"voice":   connectionv1.TypingKind_TYPING_KIND_VOICE,
		"stopped": connectionv1.TypingKind_TYPING_KIND_STOPPED,
	}
	kind, ok := kinds[d.Kind]
	if !ok {
		return nil, 0, ErrUnreadable
	}
	chat, err := d.Chat.proto()
	return chat, kind, err
}

type positionJSON struct {
	SavedAtMs int64  `json:"saved_at_ms"`
	MessageID string `json:"message_id"`
}

type readJSON struct {
	SenderID string        `json:"sender_id"`
	UpTo     *positionJSON `json:"up_to"`
}

// MarkRead reads "chat.read". The caller adds the user and device.
func (in In) MarkRead() (*chatv1.MarkReadRequest, error) {
	var d struct {
		Chat *chatJSON  `json:"chat"`
		Read []readJSON `json:"read"`
	}
	if err := in.read(&d); err != nil {
		return nil, err
	}
	chat, err := d.Chat.proto()
	if err != nil {
		return nil, err
	}
	if len(d.Read) == 0 || len(d.Read) > maxReads {
		return nil, ErrUnreadable
	}
	req := &chatv1.MarkReadRequest{Chat: chat}
	for _, r := range d.Read {
		sender, ok := cleanID(r.SenderID)
		if !ok || r.UpTo == nil || r.UpTo.SavedAtMs < 1 {
			return nil, ErrUnreadable
		}
		message, ok := cleanID(r.UpTo.MessageID)
		if !ok {
			return nil, ErrUnreadable
		}
		req.Read = append(req.Read, &chatv1.ReadUpTo{
			SenderId: sender,
			UpTo:     &commonv1.Position{SavedAtMs: r.UpTo.SavedAtMs, MessageId: message},
		})
	}
	return req, nil
}

// DeleteChat reads "chat.delete". The id of the frame is the id of the
// operation, because the app repeats it on every retry.
func (in In) DeleteChat() (*chatv1.DeleteChatRequest, error) {
	var d struct {
		Chat   *chatJSON `json:"chat"`
		UpToMs int64     `json:"up_to_ms"`
	}
	if err := in.read(&d); err != nil {
		return nil, err
	}
	chat, err := d.Chat.proto()
	if err != nil {
		return nil, err
	}
	op, ok := cleanID(in.ID)
	if !ok || d.UpToMs < 1 {
		return nil, ErrUnreadable
	}
	return &chatv1.DeleteChatRequest{OpId: op, Chat: chat, UpToMs: d.UpToMs}, nil
}

// StartCall reads "call.start". The caller adds the device.
func (in In) StartCall() (*callv1.StartRequest, error) {
	var d struct {
		CallID string    `json:"call_id"`
		Chat   *chatJSON `json:"chat"`
		Video  bool      `json:"video"`
	}
	if err := in.read(&d); err != nil {
		return nil, err
	}
	chat, err := d.Chat.proto()
	if err != nil {
		return nil, err
	}
	id, ok := cleanID(d.CallID)
	if !ok {
		return nil, ErrUnreadable
	}
	return &callv1.StartRequest{CallId: id, Chat: chat, Video: d.Video}, nil
}

// CallID reads the frames that only name a call.
func (in In) CallID() (string, error) {
	id, _, err := in.DeclineCall()
	return id, err
}

// DeclineCall reads "call.decline".
func (in In) DeclineCall() (id string, busy bool, err error) {
	var d struct {
		CallID string `json:"call_id"`
		Busy   bool   `json:"busy"`
	}
	if err := in.read(&d); err != nil {
		return "", false, err
	}
	id, ok := cleanID(d.CallID)
	if !ok {
		return "", false, ErrUnreadable
	}
	return id, d.Busy, nil
}

// Signal reads "call.signal". The payload is passed on as the JSON value that
// the app sent, whatever it is.
func (in In) Signal() (id string, payload []byte, err error) {
	var d struct {
		CallID  string          `json:"call_id"`
		Payload json.RawMessage `json:"payload"`
	}
	if err := in.read(&d); err != nil {
		return "", nil, err
	}
	id, ok := cleanID(d.CallID)
	if !ok || len(d.Payload) == 0 || string(d.Payload) == "null" || len(d.Payload) > maxSignal {
		return "", nil, ErrUnreadable
	}
	return id, d.Payload, nil
}

// Send reads "msg.send". The caller adds the sender. The error is ErrUnreadable
// or ErrInvalid.
func (in In) Send() (*chatv1.SendRequest, error) {
	var d struct {
		Chat    *chatJSON    `json:"chat"`
		PrevID  *string      `json:"prev_id"`
		Content *contentJSON `json:"content"`
	}
	if err := in.read(&d); err != nil {
		return nil, err
	}
	chat, err := d.Chat.proto()
	if err != nil {
		return nil, err
	}
	req := &chatv1.SendRequest{Chat: chat}
	id, err := uuid.Parse(in.ID)
	if err != nil || len(in.ID) != 36 || id.Version() != 7 {
		return nil, ErrInvalid
	}
	req.MessageId = id.String()
	if d.PrevID != nil && *d.PrevID != "" {
		prev, ok := cleanID(*d.PrevID)
		if !ok {
			return nil, ErrInvalid
		}
		req.PrevId = prev
	}
	if req.Content, err = d.Content.proto(); err != nil {
		return nil, err
	}
	return req, nil
}

// contentJSON is the "content" of a message, in both directions.
type contentJSON struct {
	Text      *textJSON     `json:"text,omitempty"`
	Media     *mediaJSON    `json:"media,omitempty"`
	Gif       *gifJSON      `json:"gif,omitempty"`
	Edit      *editJSON     `json:"edit,omitempty"`
	Delete    *deleteJSON   `json:"delete,omitempty"`
	Reaction  *reactionJSON `json:"reaction,omitempty"`
	ReplyTo   *replyJSON    `json:"reply_to,omitempty"`
	Mentions  *[]string     `json:"mentions,omitempty"`
	Forwarded *bool         `json:"forwarded,omitempty"`
}

type textJSON struct {
	Text string `json:"text"`
}

type mediaJSON struct {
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
	DurationMs int32  `json:"duration_ms"`
	Caption    string `json:"caption"`
}

type gifJSON struct {
	GiphyID string `json:"giphy_id"`
	URL     string `json:"url"`
	Width   int32  `json:"width"`
	Height  int32  `json:"height"`
}

type editJSON struct {
	TargetID string   `json:"target_id"`
	Text     string   `json:"text"`
	Mentions []string `json:"mentions"`
}

type deleteJSON struct {
	TargetID string `json:"target_id"`
	// Set by the server; ignored when the app sends them.
	TargetSenderID  string `json:"target_sender_id"`
	TargetSavedAtMs int64  `json:"target_saved_at_ms"`
	ByAdmin         bool   `json:"by_admin"`
}

type reactionJSON struct {
	TargetID string `json:"target_id"`
	Emoji    string `json:"emoji"`
}

type replyJSON struct {
	MessageID string `json:"message_id"`
	SenderID  string `json:"sender_id"`
	Snippet   string `json:"snippet"`
}

var mediaKinds = map[string]chatv1.MediaKind{
	"photo":    chatv1.MediaKind_MEDIA_KIND_PHOTO,
	"video":    chatv1.MediaKind_MEDIA_KIND_VIDEO,
	"voice":    chatv1.MediaKind_MEDIA_KIND_VOICE,
	"document": chatv1.MediaKind_MEDIA_KIND_DOCUMENT,
}

// proto checks the limits of the contract and converts the content.
func (c *contentJSON) proto() (*chatv1.Content, error) {
	if c == nil {
		return nil, ErrUnreadable
	}
	kinds := 0
	for _, set := range []bool{c.Text != nil, c.Media != nil, c.Gif != nil, c.Edit != nil, c.Delete != nil, c.Reaction != nil} {
		if set {
			kinds++
		}
	}
	if kinds != 1 {
		return nil, ErrInvalid
	}

	out, ok := &chatv1.Content{}, false
	switch {
	case c.Text != nil:
		ok = c.Text.Text != "" && short(c.Text.Text, maxText)
		out.Kind = &chatv1.Content_Text{Text: &chatv1.Text{Text: c.Text.Text}}
	case c.Media != nil:
		out.Kind, ok = c.Media.proto()
	case c.Gif != nil:
		ok = onGiphy(c.Gif.URL)
		out.Kind = &chatv1.Content_Gif{Gif: &chatv1.Gif{
			GiphyId: c.Gif.GiphyID, Url: c.Gif.URL, Width: c.Gif.Width, Height: c.Gif.Height,
		}}
	case c.Edit != nil:
		target, idOK := cleanID(c.Edit.TargetID)
		mentions, mentionsOK := cleanIDs(c.Edit.Mentions)
		ok = idOK && mentionsOK && short(c.Edit.Text, maxText)
		out.Kind = &chatv1.Content_Edit{Edit: &chatv1.Edit{TargetId: target, Text: c.Edit.Text, Mentions: mentions}}
	case c.Delete != nil:
		var target string
		target, ok = cleanID(c.Delete.TargetID)
		out.Kind = &chatv1.Content_Delete{Delete: &chatv1.Delete{TargetId: target}}
	case c.Reaction != nil:
		target, idOK := cleanID(c.Reaction.TargetID)
		ok = idOK && len(c.Reaction.Emoji) <= maxEmoji
		out.Kind = &chatv1.Content_Reaction{Reaction: &chatv1.Reaction{TargetId: target, Emoji: c.Reaction.Emoji}}
	}
	if !ok {
		return nil, ErrInvalid
	}
	if c.Text == nil && c.Media == nil && c.Gif == nil {
		return out, nil // the rest belongs only to new messages
	}

	if c.Mentions != nil {
		if out.Mentions, ok = cleanIDs(*c.Mentions); !ok {
			return nil, ErrInvalid
		}
	}
	out.Forwarded = c.Forwarded != nil && *c.Forwarded
	if r := c.ReplyTo; r != nil {
		message, messageOK := cleanID(r.MessageID)
		sender, senderOK := cleanID(r.SenderID)
		if !messageOK || !senderOK || !short(r.Snippet, maxSnippet) {
			return nil, ErrInvalid
		}
		out.ReplyTo = &chatv1.Reply{MessageId: message, SenderId: sender, Snippet: r.Snippet}
	}
	return out, nil
}

func (m *mediaJSON) proto() (*chatv1.Content_Media, bool) {
	file, ok := cleanID(m.FileID)
	kind, known := mediaKinds[m.Kind]
	if !ok || !known || m.SizeBytes < 0 || len(m.Preview) > maxPreview || !short(m.Caption, maxCaption) {
		return nil, false
	}
	return &chatv1.Content_Media{Media: &chatv1.Media{
		FileId: file, Kind: kind, Key: m.Key, Sha256: m.SHA256, SizeBytes: m.SizeBytes,
		MimeType: m.MimeType, FileName: m.FileName, Preview: m.Preview,
		Width: m.Width, Height: m.Height, DurationMs: m.DurationMs, Caption: m.Caption,
	}}, true
}

func short(s string, limit int) bool { return utf8.RuneCountInString(s) <= limit }

func cleanIDs(ids []string) ([]string, bool) {
	if len(ids) > maxMentions {
		return nil, false
	}
	clean := make([]string, len(ids))
	for i, id := range ids {
		var ok bool
		if clean[i], ok = cleanID(id); !ok {
			return nil, false
		}
	}
	return clean, true
}

func onGiphy(address string) bool {
	u, err := url.Parse(address)
	if err != nil || u.Scheme != "https" || u.User != nil {
		return false
	}
	host := strings.ToLower(u.Hostname())
	return host == "giphy.com" || strings.HasSuffix(host, ".giphy.com")
}
