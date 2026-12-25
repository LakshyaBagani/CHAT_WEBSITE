// Package frame translates between the JSON frames of the apps and the
// Protobuf messages of the services. docs/contracts/websocket.md describes the
// frames. It has no chat rules: it only checks shape and size.
package frame

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
)

const (
	// MaxIn is the largest frame accepted from an app.
	MaxIn = 64 << 10
	// MaxOut is the largest frame sent to an app.
	MaxOut = 512 << 10
	// MaxEntries is the largest number of entries in one log.batch.
	MaxEntries = 256
)

// Type is the "type" of a frame.
type Type string

// Frames from the app.
const (
	Hello           Type = "hello"
	Ping            Type = "ping"
	AuthRefresh     Type = "auth.refresh"
	MsgSend         Type = "msg.send"
	LogAck          Type = "log.ack"
	ChatRead        Type = "chat.read"
	ChatDelete      Type = "chat.delete"
	AppState        Type = "app.state"
	PresenceWatch   Type = "presence.watch"
	PresenceUnwatch Type = "presence.unwatch"
	Typing          Type = "typing"
	CallStart       Type = "call.start"
	CallAccept      Type = "call.accept"
	CallDecline     Type = "call.decline"
	CallHangup      Type = "call.hangup"
	CallJoin        Type = "call.join"
)

// Frames in both directions.
const (
	CallRinging Type = "call.ringing"
	CallSignal  Type = "call.signal"
)

// Frames from the server.
const (
	Welcome          Type = "welcome"
	Pong             Type = "pong"
	OK               Type = "ok"
	Error            Type = "error"
	MsgAck           Type = "msg.ack"
	MsgReject        Type = "msg.reject"
	LogBatch         Type = "log.batch"
	PresenceWatching Type = "presence.watching"
	PresenceUpdate   Type = "presence.update"
	TypingUpdate     Type = "typing.update"
	CallStarted      Type = "call.started"
	CallJoined       Type = "call.joined"
	CallIncoming     Type = "call.incoming"
	CallAccepted     Type = "call.accepted"
	CallStopped      Type = "call.stopped"
	CallAvailable    Type = "call.available"
	TransferUpdate   Type = "transfer.update"
	MediaRequested   Type = "media.requested"
	MediaReady       Type = "media.ready"
)

var (
	// ErrUnreadable means that the data of a frame does not have the form that
	// its type needs.
	ErrUnreadable = errors.New("unreadable frame")
	// ErrInvalid means that a message can be read but breaks a limit. It can
	// never be sent as it is.
	ErrInvalid = errors.New("invalid message")
)

// In is a frame from the app. Data can hold message text or a token: never log it.
type In struct {
	Type Type
	ID   string // made by the app; comes back in the answer
	Data json.RawMessage
}

// Decode reads the outer part of a frame. Its errors never contain the input.
func Decode(p []byte) (In, error) {
	var f struct {
		Type Type            `json:"type"`
		ID   string          `json:"id"`
		Data json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(p, &f); err != nil || f.Type == "" {
		return In{}, ErrUnreadable
	}
	return In(f), nil
}

// Out is a frame for the app, ready to be written.
type Out struct {
	Type Type
	Body []byte
}

// Disposable reports whether the frame may be dropped when the app reads too
// slowly, because a newer one replaces it.
func (o Out) Disposable() bool { return o.Type == PresenceUpdate || o.Type == TypingUpdate }

type envelope struct {
	Type Type   `json:"type"`
	ID   string `json:"id,omitempty"`
	Data any    `json:"data,omitempty"`
}

// build encodes a frame. data must be one of this package's own structs, so
// that encoding cannot fail.
func build(t Type, id string, data any) Out {
	body, err := marshal(envelope{Type: t, ID: id, Data: data})
	if err != nil {
		panic(fmt.Sprintf("frame: %s cannot be encoded: %T", t, err))
	}
	return Out{Type: t, Body: body}
}

// marshal is json.Marshal without the escapes for HTML, which make text longer.
func marshal(v any) ([]byte, error) {
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return bytes.TrimSuffix(b.Bytes(), []byte("\n")), nil
}
