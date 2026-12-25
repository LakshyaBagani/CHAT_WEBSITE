package grpcapi

import (
	"net/url"
	"strings"
	"unicode/utf8"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
)

// Limits from docs/contracts/websocket.md.
const (
	maxText     = 4096
	maxCaption  = 1024
	maxPreview  = 8 << 10
	maxSnippet  = 200
	maxMentions = 50
	maxEmoji    = 32 // bytes
	maxMessage  = 64 << 10
)

// isID accepts the one form that is stored: 36 characters in lower case.
func isID(text string) bool {
	id, err := uuid.Parse(text)
	return err == nil && id.String() == text
}

func isMessageID(text string) bool {
	id, err := uuid.Parse(text)
	return err == nil && id.String() == text && id.Version() == 7
}

func isChat(c *commonv1.ChatRef) bool {
	return isID(c.GetId()) && (c.Kind == commonv1.ChatKind_CHAT_KIND_DIRECT || c.Kind == commonv1.ChatKind_CHAT_KIND_GROUP)
}

func short(s string, limit int) bool {
	return utf8.ValidString(s) && utf8.RuneCountInString(s) <= limit
}

func areIDs(ids []string) bool {
	if len(ids) > maxMentions {
		return false
	}
	for _, id := range ids {
		if !isID(id) {
			return false
		}
	}
	return true
}

// clean checks the content of a message and returns it without the fields that
// only the server may set. It is false if a limit is broken.
func clean(c *chatv1.Content) (*chatv1.Content, bool) {
	if proto.Size(c) > maxMessage {
		return nil, false
	}
	ok := false
	switch kind := c.GetKind().(type) {
	case *chatv1.Content_Text:
		ok = kind.Text.GetText() != "" && short(kind.Text.GetText(), maxText)
	case *chatv1.Content_Media:
		m := kind.Media
		_, known := chatv1.MediaKind_name[int32(m.GetKind())]
		ok = isID(m.GetFileId()) && known && m.GetKind() != chatv1.MediaKind_MEDIA_KIND_UNSPECIFIED &&
			m.GetSizeBytes() >= 0 && len(m.GetPreview()) <= maxPreview && short(m.GetCaption(), maxCaption)
	case *chatv1.Content_Gif:
		ok = onGiphy(kind.Gif.GetUrl())
	case *chatv1.Content_Edit:
		e := kind.Edit
		return &chatv1.Content{Kind: kind}, isID(e.GetTargetId()) && short(e.GetText(), maxText) && areIDs(e.GetMentions())
	case *chatv1.Content_Delete:
		target := kind.Delete.GetTargetId()
		return &chatv1.Content{Kind: &chatv1.Content_Delete{Delete: &chatv1.Delete{TargetId: target}}}, isID(target)
	case *chatv1.Content_Reaction:
		return &chatv1.Content{Kind: kind}, isID(kind.Reaction.GetTargetId()) && len(kind.Reaction.GetEmoji()) <= maxEmoji
	}
	if r := c.GetReplyTo(); r != nil {
		ok = ok && isID(r.MessageId) && isID(r.SenderId) && short(r.Snippet, maxSnippet)
	}
	return c, ok && areIDs(c.GetMentions())
}

func onGiphy(address string) bool {
	u, err := url.Parse(address)
	if err != nil || u.Scheme != "https" || u.User != nil {
		return false
	}
	host := strings.ToLower(u.Hostname())
	return host == "giphy.com" || strings.HasSuffix(host, ".giphy.com")
}
