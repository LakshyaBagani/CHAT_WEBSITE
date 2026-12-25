package notification

import (
	"strconv"

	"github.com/google/uuid"

	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
)

const (
	hiddenText   = "New message"
	generalTitle = "Chat App" // when the name is not known

	// Both providers take at most 4 KB.
	maxTitle = 100 // characters
	maxText  = 200
)

// Names are what an alert shows. Unknown ones are empty.
type Names struct {
	Sender logging.Content
	Group  logging.Content
}

// build makes the push for one phone. ok is false if the phone cannot get it: an
// iPhone without a token for calls cannot ring.
func build(c Command, to Phone, names Names) (p Push, ok bool) {
	p = Push{
		ID:      uuid.NewSHA1(c.Event.UUID, to.Device.UUID[:]),
		Token:   to.Token,
		Data:    map[string]string{"type": string(c.Kind)},
		Expires: c.Expires,
	}
	if c.Kind != StopRing { // which names only the call
		p.Data["chat_kind"], p.Data["chat_id"] = string(c.Chat.Kind), c.Chat.ID.String()
	}
	switch c.Kind {
	case Message:
		p.Kind, p.Tag, p.Thread = Alert, c.Message.String(), c.Chat.thread()
		p.Data["message_id"], p.Data["sender_id"] = c.Message.String(), c.Sender.String()
		p.Title = title(c.Chat, names)
		text := cut(c.Preview.Reveal(), maxText)
		switch {
		case to.HideText || text == "":
			text = hiddenText
		case c.Chat.Kind == Group && !names.Sender.IsZero():
			text = cut(names.Sender.Reveal(), maxTitle) + ": " + text
		}
		p.Body = logging.NewSecret(text)
	case Retract:
		p.Kind = Silent
		p.Data["message_id"] = c.Message.String()
	case Dismiss:
		p.Kind = Silent
		p.Data["up_to_ms"] = strconv.FormatInt(c.UpTo.UnixMilli(), 10)
	case MissedCall:
		p.Kind, p.Tag, p.Thread = Alert, c.Call.String(), c.Chat.thread()
		addCall(p.Data, c)
		p.Title = title(c.Chat, names)
		text := "Missed call"
		if c.Video {
			text = "Missed video call"
		}
		p.Body = logging.NewSecret(text)
	case RingCall:
		p.Kind = Ring
		addCall(p.Data, c)
		if to.Platform == IOS {
			p.Token = to.Voip
		}
	case StopRing:
		p.Kind = Silent
		if to.Platform == Android {
			p.Kind = Ring // as urgent as the ringing itself
		}
		p.Data["call_id"] = c.Call.String()
	}
	return p, !p.Token.IsZero()
}

func addCall(data map[string]string, c Command) {
	data["call_id"], data["sender_id"] = c.Call.String(), c.Sender.String()
	data["video"] = strconv.FormatBool(c.Video)
}

func (c Chat) thread() string { return string(c.Kind) + ":" + c.ID.String() }

func title(chat Chat, names Names) logging.Content {
	name := names.Sender
	if chat.Kind == Group {
		name = names.Group
	}
	if name.IsZero() {
		return logging.NewSecret(generalTitle)
	}
	return logging.NewSecret(cut(name.Reveal(), maxTitle))
}

// cut returns the first n characters.
func cut(s string, n int) string {
	for i := range s {
		if n == 0 {
			return s[:i]
		}
		n--
	}
	return s
}
