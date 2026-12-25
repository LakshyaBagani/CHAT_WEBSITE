package grpcapi

import (
	"strings"
	"testing"

	"github.com/google/uuid"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
)

func TestClean(t *testing.T) {
	t.Parallel()
	id := uuid.NewString()
	text := func(s string) *chatv1.Content {
		return &chatv1.Content{Kind: &chatv1.Content_Text{Text: &chatv1.Text{Text: s}}}
	}
	gif := func(address string) *chatv1.Content {
		return &chatv1.Content{Kind: &chatv1.Content_Gif{Gif: &chatv1.Gif{Url: address}}}
	}
	media := func(m *chatv1.Media) *chatv1.Content { return &chatv1.Content{Kind: &chatv1.Content_Media{Media: m}} }
	photo := chatv1.MediaKind_MEDIA_KIND_PHOTO
	with := func(c *chatv1.Content, change func(*chatv1.Content)) *chatv1.Content { change(c); return c }
	for name, tt := range map[string]struct {
		content *chatv1.Content
		ok      bool
	}{
		"text":                 {text("hi"), true},
		"longest text":         {text(strings.Repeat("ß", maxText)), true},
		"too long":             {text(strings.Repeat("ß", maxText+1)), false},
		"empty text":           {text(""), false},
		"not UTF-8":            {text("\xff"), false},
		"nothing":              {nil, false},
		"media":                {media(&chatv1.Media{FileId: id, Kind: photo}), true},
		"media without file":   {media(&chatv1.Media{Kind: photo}), false},
		"media of no kind":     {media(&chatv1.Media{FileId: id}), false},
		"media of a new kind":  {media(&chatv1.Media{FileId: id, Kind: 99}), false},
		"large preview":        {media(&chatv1.Media{FileId: id, Kind: photo, Preview: make([]byte, maxPreview+1)}), false},
		"gif":                  {gif("https://media1.giphy.com/x.gif"), true},
		"gif from elsewhere":   {gif("https://giphy.com.example.com/x.gif"), false},
		"gif without TLS":      {gif("http://media.giphy.com/x.gif"), false},
		"gif with a user":      {gif("https://a@giphy.com/x.gif"), false},
		"reaction":             {&chatv1.Content{Kind: &chatv1.Content_Reaction{Reaction: &chatv1.Reaction{TargetId: id}}}, true},
		"reaction to nothing":  {&chatv1.Content{Kind: &chatv1.Content_Reaction{Reaction: &chatv1.Reaction{}}}, false},
		"edit of nothing":      {&chatv1.Content{Kind: &chatv1.Content_Edit{Edit: &chatv1.Edit{Text: "x"}}}, false},
		"mentions":             {with(text("x"), func(c *chatv1.Content) { c.Mentions = []string{id} }), true},
		"mention of no user":   {with(text("x"), func(c *chatv1.Content) { c.Mentions = []string{"x"} }), false},
		"too many mentions":    {with(text("x"), func(c *chatv1.Content) { c.Mentions = make([]string, maxMentions+1) }), false},
		"reply":                {with(text("x"), func(c *chatv1.Content) { c.ReplyTo = &chatv1.Reply{MessageId: id, SenderId: id} }), true},
		"reply to nothing":     {with(text("x"), func(c *chatv1.Content) { c.ReplyTo = &chatv1.Reply{} }), false},
		"larger than possible": {with(text("x"), func(c *chatv1.Content) { c.ReplyTo = &chatv1.Reply{Snippet: strings.Repeat("x", maxMessage)} }), false},
	} {
		if _, ok := clean(tt.content); ok != tt.ok {
			t.Errorf("%s: %v", name, ok)
		}
	}
	// Only the server says whose message was deleted, and by whom.
	c, ok := clean(&chatv1.Content{Kind: &chatv1.Content_Delete{Delete: &chatv1.Delete{TargetId: id, TargetSenderId: "x", ByAdmin: true}}})
	if d := c.GetDelete(); !ok || d.TargetSenderId != "" || d.ByAdmin || d.TargetId != id {
		t.Errorf("delete %v", d)
	}
}
