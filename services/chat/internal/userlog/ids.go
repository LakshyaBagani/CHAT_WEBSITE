package userlog

import (
	"encoding/hex"
	"hash/maphash"
	"math/bits"
	"slices"
	"time"

	"github.com/google/uuid"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
)

// recentIDs remembers the records of message ids, and forgets the one that was not
// used for the longest time. A user has up to 1,000 of them for hours, so they are in
// one block without pointers: about 100 bytes for each, and nothing in it that the
// garbage collector has to follow.
//
// It belongs to the goroutine that owns the State. Nobody gets a view into the block:
// what it returns does not change later.
type recentIDs struct {
	max int // below 1<<16, because a place has 16 bits
	// A place is an index in records. records[0] is no id: it closes the ring of the
	// order, so its older is the newest record, and its newer the oldest.
	records []idRecord
	heads   []uint16 // by hash: the place of the first record, or 0; idRecord.next has the others
	seed    maphash.Seed
	apart   map[uint16]apartID // by place
}

// idRecord is an id with its IdRow, or an id that certainly does not exist.
type idRecord struct {
	id, sender, device, chat uuid.UUID
	savedAtMs, seq           int64
	cameNs                   int64  // since 1970
	newer, older             uint16 // the order of use
	next                     uint16 // the next place with the same hash
	has                      idFlags
	chatKind                 uint8
}

const idRecordBytes = 96

// idFlags say what an idRecord has. An empty text is not the same as the UUID that
// is all zeros.
type idFlags uint8

const (
	hasRow idFlags = 1 << iota // the id exists
	hasTime
	hasSender
	hasDevice
	hasChat
	hasChatID
	isHidden
	isApart // id and row are in recentIDs.apart, because packing would change them
)

// apartID is an id, or a row, that does not fit into an idRecord exactly.
type apartID struct {
	id  string
	row *chatv1.IdRow // nil: it does not exist
}

func newRecentIDs(limit int) *recentIDs {
	const first = 8
	return &recentIDs{max: limit, records: make([]idRecord, 1, first), heads: make([]uint16, first), seed: maphash.MakeSeed()}
}

func (r *recentIDs) len() int { return len(r.records) - 1 }

// bytes is the memory that it takes.
func (r *recentIDs) bytes() int {
	return cap(r.records)*idRecordBytes + cap(r.heads)*2 + len(r.apart)*4*rowOverhead
}

// get returns the record of an id, or nil if it certainly does not exist. known is
// false if nothing is remembered about it.
func (r *recentIDs) get(id string) (row *chatv1.IdRow, known bool) {
	at := r.find(newIDKey(id))
	if at == 0 {
		return nil, false
	}
	r.unlink(at)
	r.linkNewest(at)
	return r.row(at), true
}

// put notes the record of an id, or with nil that it does not exist, and when it came. If it
// has to forget a record that exists, it returns the time at which that one came.
func (r *recentIDs) put(id string, row *chatv1.IdRow, came time.Time) (forgotten time.Time, ok bool) {
	key := newIDKey(id)
	at := r.find(key)
	if at != 0 {
		r.unlink(at)
	} else {
		if r.len() == r.max {
			at, forgotten, ok = r.dropOldest()
		} else {
			if len(r.records) == cap(r.records) {
				r.grow()
			}
			r.records = append(r.records, idRecord{})
			at = uint16(len(r.records) - 1)
		}
		r.linkHash(at, key)
	}
	r.linkNewest(at)

	rec := &r.records[at]
	delete(r.apart, at)
	if !rec.pack(key, row) {
		if r.apart == nil {
			r.apart = map[uint16]apartID{}
		}
		r.apart[at] = apartID{id, row}
		rec.has |= isApart
	}
	if !came.IsZero() {
		rec.cameNs = came.UnixNano()
		rec.has |= hasTime
	}
	return forgotten, ok
}

// rows returns what exists, the least recently used first.
func (r *recentIDs) rows() []Row {
	rows := make([]Row, 0, r.len())
	for at := r.records[0].newer; at != 0; at = r.records[at].newer {
		rec := &r.records[at]
		if rec.has&hasRow == 0 {
			continue
		}
		id := r.apart[at].id
		if rec.has&isApart == 0 {
			id = string(appendID(nil, rec.id))
		}
		rows = append(rows, Row{RowKey: RowKey{KindID, id}, Body: r.row(at)})
	}
	return rows
}

func (r *recentIDs) row(at uint16) *chatv1.IdRow {
	if rec := &r.records[at]; rec.has&isApart == 0 {
		return rec.unpack()
	}
	return r.apart[at].row
}

// dropOldest forgets the record that was not used for the longest time. Its place is free
// then. existed: it was the record of an id that exists.
func (r *recentIDs) dropOldest() (at uint16, came time.Time, existed bool) {
	at = r.records[0].newer
	rec := &r.records[at]
	if rec.has&hasTime != 0 {
		came = time.Unix(0, rec.cameNs)
	}
	before := r.head(r.key(at))
	for *before != at {
		before = &r.records[*before].next
	}
	*before = rec.next
	r.unlink(at)
	return at, came, rec.has&hasRow != 0
}

// grow makes the block half as large again. Until it is full, each record is moved about
// twice.
func (r *recentIDs) grow() {
	size := min(cap(r.records)*3/2, r.max+1)
	r.records = append(slices.Grow([]idRecord(nil), size), r.records...) // its capacity is all that the allocator gives
	r.heads = make([]uint16, 1<<bits.Len(uint(cap(r.records)-1)))
	for at := 1; at < len(r.records); at++ {
		r.linkHash(uint16(at), r.key(uint16(at)))
	}
}

// find returns the place of an id, or 0. The hash only says where to look: what counts is
// the whole id.
func (r *recentIDs) find(key idKey) uint16 {
	at := *r.head(key)
	for at != 0 {
		rec := &r.records[at]
		if rec.has&isApart != 0 && r.apart[at].id == key.text || rec.has&isApart == 0 && key.exact && rec.id == key.id {
			return at
		}
		at = rec.next
	}
	return 0
}

func (r *recentIDs) head(key idKey) *uint16 {
	var hash uint64
	if key.exact {
		hash = maphash.Bytes(r.seed, key.id[:])
	} else {
		hash = maphash.String(r.seed, key.text)
	}
	return &r.heads[hash&uint64(len(r.heads)-1)]
}

// key returns the key of the record at a place, for head.
func (r *recentIDs) key(at uint16) idKey {
	if rec := &r.records[at]; rec.has&isApart == 0 {
		return idKey{id: rec.id, exact: true}
	}
	return newIDKey(r.apart[at].id)
}

func (r *recentIDs) linkHash(at uint16, key idKey) {
	head := r.head(key)
	r.records[at].next, *head = *head, at
}

func (r *recentIDs) linkNewest(at uint16) {
	newest := r.records[0].older
	r.records[at].newer, r.records[at].older = 0, newest
	r.records[newest].newer, r.records[0].older = at, at
}

func (r *recentIDs) unlink(at uint16) {
	newer, older := r.records[at].newer, r.records[at].older
	r.records[newer].older, r.records[older].newer = older, newer
}

// pack sets everything but the links and the time. It reports whether unpack returns exactly
// this id and row.
func (rec *idRecord) pack(key idKey, row *chatv1.IdRow) bool {
	*rec = idRecord{id: key.id, newer: rec.newer, older: rec.older, next: rec.next}
	if row == nil {
		return key.exact
	}
	kind := row.Chat.GetKind()
	rec.has, rec.savedAtMs, rec.seq, rec.chatKind = hasRow, row.SavedAtMs, row.Seq, uint8(kind)
	if row.Hidden {
		rec.has |= isHidden
	}
	exact := key.exact && commonv1.ChatKind(rec.chatKind) == kind && len(row.ProtoReflect().GetUnknown()) == 0
	if row.Chat != nil {
		rec.has |= hasChat
		exact = exact && len(row.Chat.ProtoReflect().GetUnknown()) == 0
	}
	for _, text := range []struct {
		value string
		into  *uuid.UUID
		flag  idFlags
	}{{row.SenderId, &rec.sender, hasSender}, {row.SenderDeviceId, &rec.device, hasDevice}, {row.Chat.GetId(), &rec.chat, hasChatID}} {
		if text.value != "" {
			id := newIDKey(text.value)
			*text.into = id.id
			rec.has |= text.flag
			exact = exact && id.exact
		}
	}
	return exact
}

// unpack makes the row again, or returns nil if the id does not exist.
func (rec *idRecord) unpack() *chatv1.IdRow {
	if rec.has&hasRow == 0 {
		return nil
	}
	var buf [3 * 36]byte // one string for all three
	text := buf[:0]
	if rec.has&hasSender != 0 {
		text = appendID(text, rec.sender)
	}
	if rec.has&hasDevice != 0 {
		text = appendID(text, rec.device)
	}
	if rec.has&hasChatID != 0 {
		text = appendID(text, rec.chat)
	}
	rest := string(text)
	next := func(flag idFlags) (id string) {
		if rec.has&flag != 0 {
			id, rest = rest[:36], rest[36:]
		}
		return id
	}
	row := &chatv1.IdRow{SavedAtMs: rec.savedAtMs, Seq: rec.seq, Hidden: rec.has&isHidden != 0}
	row.SenderId = next(hasSender)
	row.SenderDeviceId = next(hasDevice)
	if rec.has&hasChat != 0 {
		row.Chat = &commonv1.ChatRef{Kind: commonv1.ChatKind(rec.chatKind), Id: next(hasChatID)}
	}
	return row
}

// idKey is the text of an id with the 16 bytes that stand for it. They do so only if
// exact is set: capital letters, for example, make another text, and so another id.
type idKey struct {
	text  string
	id    uuid.UUID
	exact bool // id.String() is text
}

func newIDKey(text string) idKey {
	key := idKey{text: text}
	if len(text) != 36 {
		return key
	}
	id, err := uuid.Parse(text)
	if err != nil {
		return key
	}
	var buf [36]byte
	key.id, key.exact = id, string(appendID(buf[:0], id)) == text
	return key
}

// appendID adds what id.String returns, without an allocation.
func appendID(text []byte, id uuid.UUID) []byte {
	text = hex.AppendEncode(text, id[:4])
	for _, part := range [...][]byte{id[4:6], id[6:8], id[8:10], id[10:]} {
		text = hex.AppendEncode(append(text, '-'), part)
	}
	return text
}
