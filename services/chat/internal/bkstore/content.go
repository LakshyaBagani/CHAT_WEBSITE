package bkstore

import (
	"container/list"
	"crypto/sha256"
	"fmt"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
)

// contentKey names what a person wrote in one message.
type contentKey [16]byte

// content is what a person wrote. All rows with the message share one: a message
// to a group is saved once in each range, however many members it has.
//
// The mutex of the range guards it. data itself is never changed.
type content struct {
	key  contentKey
	size int
	refs int // rows that have it

	data  []byte        // nil: only in the ledger
	place *list.Element // in the cache

	at    place // where it is saved
	saved bool  // at is known; the entry may still be on its way
	era   int64 // of the state, when a change brought it; 0: it was read. Only with rows on the disk
}

// contentOverhead is about what a content in the cache costs beside its data.
const contentOverhead = 250

// place is where a content is in BookKeeper.
type place struct {
	ledger LedgerID
	entry  int64
	index  int32 // in the contents of the entry
}

// smallest is the size from which a content is not kept in its row. A key and
// its bookkeeping are not worth it for less.
const smallest = 32

func keyOf(message string, data []byte) (key contentKey) {
	h := sha256.New()
	h.Write([]byte(message))
	h.Write([]byte{0})
	h.Write(data)
	copy(key[:], h.Sum(nil))
	return key
}

// withoutContent returns the message in a row, or nil, and the row without what
// the person wrote. The row itself is not changed: others read it too.
func withoutContent(body proto.Message) (m *chatv1.Message, bare proto.Message) {
	if m = messageOf(body); m == nil {
		return nil, body
	}
	lean := except(m, "content")
	switch row := body.(type) {
	case *chatv1.LogEntry:
		e := except(row, "message")
		e.Body = &chatv1.LogEntry_Message{Message: lean}
		return m, e
	case *chatv1.TaskRow:
		work := except(row.GetCopy(), "message")
		work.Message = lean
		t := except(row, "copy")
		t.Work = &chatv1.TaskRow_Copy{Copy: work}
		return m, t
	}
	return nil, body
}

// except copies all fields but one. The copy shares what they point to.
func except[M proto.Message](m M, field protoreflect.Name) M {
	from := m.ProtoReflect()
	to := from.New()
	from.Range(func(f protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		if f.Name() != field {
			to.Set(f, v)
		}
		return true
	})
	to.SetUnknown(from.GetUnknown())
	return to.Interface().(M)
}

// messageOf is where the content of a row goes.
func messageOf(body proto.Message) *chatv1.Message {
	switch row := body.(type) {
	case *chatv1.LogEntry:
		return row.GetMessage()
	case *chatv1.TaskRow:
		return row.GetCopy().GetMessage()
	}
	return nil
}

var stable = proto.MarshalOptions{Deterministic: true}

// encode makes the two parts of a row. data is nil if the row has all of it.
func encode(body proto.Message) (row []byte, key contentKey, data []byte, err error) {
	if m, bare := withoutContent(body); m != nil && proto.Size(m.Content) >= smallest {
		if data, err = stable.Marshal(m.Content); err != nil {
			return nil, key, nil, fmt.Errorf("bookkeeper: encode a content: %w", err)
		}
		key, body = keyOf(m.MessageId, data), bare
	}
	if row, err = proto.Marshal(body); err != nil {
		return nil, key, nil, fmt.Errorf("bookkeeper: encode a row: %w", err)
	}
	return row, key, data, nil
}

func newBody(k userlog.Kind) (proto.Message, error) {
	switch k {
	case kindEntry:
		return &chatv1.LogEntry{}, nil
	case kindPlainTask:
		return &chatv1.TaskRow{}, nil
	case kindPlainID:
		return &chatv1.IdRow{}, nil
	}
	return userlog.NewBody(k)
}

// decode puts a row together again.
func decode[M proto.Message](kind userlog.Kind, row, data []byte) (M, error) {
	var none M
	body, err := newBody(kind)
	if err == nil {
		err = proto.Unmarshal(row, body)
	}
	if m := messageOf(body); err == nil && data != nil && m != nil {
		m.Content = &chatv1.Content{}
		err = proto.Unmarshal(data, m.Content)
	}
	if err != nil {
		return none, fmt.Errorf("bookkeeper: a row is damaged: %w", err)
	}
	typed, ok := body.(M)
	if !ok {
		return none, fmt.Errorf("bookkeeper: a row of kind %s has the wrong type", kind)
	}
	return typed, nil
}

// cache keeps the contents that were used last, up to some bytes. Contents that
// are not on the disks yet stay in memory in any case.
type cache struct {
	limit, used int64
	order       *list.List     // of *content, the last used first
	each        int64          // is added to the size of each one
	gone        func(*content) // hears what was dropped; may be nil
}

func newCache(limit int64) *cache { return &cache{limit: limit, order: list.New()} }

// use notes that a content is used. saved: it is on the disks, so it can also
// be forgotten.
func (c *cache) use(x *content, saved bool) {
	if x.place != nil {
		c.order.MoveToFront(x.place)
		return
	}
	if x.data == nil || !saved {
		return
	}
	x.place = c.order.PushFront(x)
	c.used += int64(len(x.data)) + c.each
	for c.used > c.limit && c.order.Len() > 0 {
		c.drop(c.order.Back().Value.(*content))
	}
}

func (c *cache) drop(x *content) {
	if x.place != nil {
		c.order.Remove(x.place)
		c.used -= int64(len(x.data)) + c.each
		x.place, x.data = nil, nil
		if c.gone != nil {
			c.gone(x)
		}
	}
}
