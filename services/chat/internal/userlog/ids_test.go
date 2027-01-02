package userlog

import (
	"bytes"
	"container/list"
	"encoding/binary"
	"fmt"
	"hash/maphash"
	"math/rand/v2"
	"reflect"
	"runtime"
	"runtime/metrics"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
)

// idList is how ids were remembered before recentIDs: one list and one map of whole rows.
// It is the model that recentIDs must equal.
type idList struct {
	max   int
	order *list.List // of *idListItem, the last used first
	items map[string]*list.Element
}

type idListItem struct {
	key string
	row *chatv1.IdRow
	at  time.Time
}

func newIDList(limit int) *idList {
	return &idList{max: limit, order: list.New(), items: map[string]*list.Element{}}
}

func (r *idList) get(key string) (row *chatv1.IdRow, known bool) {
	e := r.items[key]
	if e == nil {
		return nil, false
	}
	r.order.MoveToFront(e)
	return e.Value.(*idListItem).row, true
}

func (r *idList) put(key string, row *chatv1.IdRow, at time.Time) (forgotten time.Time, ok bool) {
	if e := r.items[key]; e != nil {
		it := e.Value.(*idListItem)
		it.row, it.at = row, at
		r.order.MoveToFront(e)
		return forgotten, false
	}
	r.items[key] = r.order.PushFront(&idListItem{key, row, at})
	if len(r.items) <= r.max {
		return forgotten, false
	}
	oldest := r.order.Back()
	r.order.Remove(oldest)
	it := oldest.Value.(*idListItem)
	delete(r.items, it.key)
	return it.at, it.row != nil
}

func (r *idList) rows() (rows []Row) {
	for e := r.order.Back(); e != nil; e = e.Prev() {
		if it := e.Value.(*idListItem); it.row != nil {
			rows = append(rows, Row{RowKey: RowKey{KindID, it.key}, Body: it.row})
		}
	}
	return rows
}

// idPair does everything with both and compares what they say.
type idPair struct {
	t     testing.TB
	s     *State // for the new one, with everything around it
	old   *idList
	since time.Time // State.journal.since as the old one has it

	given []givenRow // what was returned earlier must not change later
	steps int
	did   []didStep // the last ones
}

type givenRow struct{ row, then *chatv1.IdRow }

type didStep struct {
	format string
	args   []any
}

func newIDPair(t testing.TB, limit int) *idPair {
	p := &idPair{t: t, s: NewState(UserID{1}, Limits{Split: Split{Journal: true}}, Static{}, Loaded{}, start), old: newIDList(limit)}
	p.s.ids = newRecentIDs(limit)
	return p
}

func (p *idPair) step(format string, args ...any) {
	p.steps++
	p.did = append(p.did[max(0, len(p.did)-20):], didStep{format, args})
}

func (p *idPair) fail(format string, args ...any) {
	p.t.Helper()
	for _, d := range p.did {
		p.t.Logf(d.format, d.args...)
	}
	p.t.Fatalf("step %d: "+format, append([]any{p.steps}, args...)...)
}

func (p *idPair) put(id string, row *chatv1.IdRow, at time.Time) {
	p.t.Helper()
	p.step("put %q %v at %v", id, row, at)
	p.s.putID(id, row, at)
	if dropped, ok := p.old.put(id, row, at); ok && dropped.After(p.since) {
		p.since = dropped
	}
	if !p.s.journal.since.Equal(p.since) {
		p.fail("since %v, want %v", p.s.journal.since, p.since)
	}
	p.check()
}

func (p *idPair) ask(id string) {
	p.t.Helper()
	p.step("ask %q", id)
	row, known := p.s.id(id)
	wantRow, wantKnown := p.old.get(id)
	if known != wantKnown || !sameRow(row, wantRow) {
		p.fail("%q: got %v %v, want %v %v", id, row, known, wantRow, wantKnown)
	}
	if row != nil && len(p.given) < 200 {
		p.given = append(p.given, givenRow{row, proto.CloneOf(row)})
	}
	p.check()
}

// sameRow compares what would be saved, byte for byte. A nil row is not an empty one.
func sameRow(a, b *chatv1.IdRow) bool {
	return (a == nil) == (b == nil) && proto.Equal(a, b) && bytes.Equal(encoded(a), encoded(b))
}

func encoded(m proto.Message) []byte {
	data, err := proto.MarshalOptions{Deterministic: true, AllowPartial: true}.Marshal(m)
	if err != nil {
		return []byte(err.Error()) // a text that is no UTF-8: both must refuse it
	}
	return data
}

// check looks at the links and the size, without changing the order.
func (p *idPair) check() {
	p.t.Helper()
	r := p.s.ids
	if r.len() != len(p.old.items) || r.len() > r.max {
		p.fail("%d ids, want %d", r.len(), len(p.old.items))
	}
	if r.len() > 64 && p.steps%64 != 0 {
		return // it is slow
	}
	e := p.old.order.Back()
	for at := r.records[0].newer; at != 0; at = r.records[at].newer {
		if r.records[r.records[at].newer].older != at || e == nil {
			p.fail("the order is broken at %d", at)
		}
		if want := e.Value.(*idListItem).key; r.find(newIDKey(want)) != at {
			p.fail("%q is not at its place", want)
		}
		e = e.Prev()
	}
	if e != nil {
		p.fail("the order ends before %q", e.Value.(*idListItem).key)
	}
}

// same compares everything that exists, in order, as a slave would get it.
func (p *idPair) same() {
	p.t.Helper()
	got, want := p.s.ids.rows(), p.old.rows()
	if len(got) != len(want) {
		p.fail("%d rows, want %d", len(got), len(want))
	}
	for i := range got {
		if got[i].RowKey != want[i].RowKey || !sameRow(got[i].Body.(*chatv1.IdRow), want[i].Body.(*chatv1.IdRow)) {
			p.fail("row %d is %v, want %v", i, got[i], want[i])
		}
	}
	for _, g := range p.given {
		if !proto.Equal(g.row, g.then) {
			p.fail("a row that was returned is now %v, and was %v", g.row, g.then)
		}
	}
}

// takeOver replaces both by what a slave would have that becomes the master.
func (p *idPair) takeOver(now time.Time) {
	p.t.Helper()
	p.same()
	p.step("take over")
	limit := p.s.ids.max
	old := newIDList(limit)
	for _, r := range p.old.rows() {
		old.put(r.Sort, r.Body.(*chatv1.IdRow), now)
	}
	p.old, p.since = old, time.Time{}

	update, err := p.s.Snapshot(now).CacheUpdate(p.s.owner)
	if err != nil {
		p.t.Fatal(err)
	}
	p.s = must(ApplyUpdate(nil, p.s.owner, p.s.limits, update, now))
	ids := newRecentIDs(limit) // a small one, as before
	for _, r := range p.s.ids.rows() {
		ids.put(r.Sort, r.Body.(*chatv1.IdRow), now)
	}
	p.s.ids = ids
	p.same()
}

// strangeIDs are other texts for an id, and texts that are no UUID.
func strangeIDs(id string) []string {
	return []string{
		"", strings.ToUpper(id), strings.ToUpper(id[:1]) + id[1:], id[:35] + strings.ToUpper(id[35:]), strings.ReplaceAll(id, "-", ""),
		"{" + id + "}", "urn:uuid:" + id, id + " ", " " + id[:35], id[:35], id[:8] + id[9:20] + "-" + id[20:], strings.Repeat("-", 36), strings.Repeat("g", 36),
		"prev", "*", "é" + id[2:], uuid.Nil.String(), strings.ReplaceAll(uuid.Nil.String(), "-", ""), uuid.Max.String(), strings.ToUpper(uuid.Max.String()),
	}
}

func randomUUID(rnd *rand.Rand) string {
	var id uuid.UUID
	binary.BigEndian.PutUint64(id[:], rnd.Uint64())
	binary.BigEndian.PutUint64(id[8:], rnd.Uint64())
	return id.String()
}

// randomRow makes a row as the service does, or one that only another version could make.
func randomRow(rnd *rand.Rand) *chatv1.IdRow {
	anyID := func() string {
		id := randomUUID(rnd)
		if rnd.IntN(8) > 0 {
			return id
		}
		strange := strangeIDs(id)
		return strange[rnd.IntN(len(strange))]
	}
	row := &chatv1.IdRow{SavedAtMs: rnd.Int64(), Seq: rnd.Int64N(1000)}
	switch rnd.IntN(10) {
	case 0:
		return nil
	case 1:
		return row // an event
	case 2:
		row.SavedAtMs, row.Seq = -row.SavedAtMs, -row.Seq
	}
	row.SenderId, row.SenderDeviceId, row.Hidden = anyID(), anyID(), rnd.IntN(5) == 0
	kinds := []commonv1.ChatKind{commonv1.ChatKind_CHAT_KIND_DIRECT, commonv1.ChatKind_CHAT_KIND_DIRECT, commonv1.ChatKind_CHAT_KIND_GROUP, commonv1.ChatKind_CHAT_KIND_GROUP, 0, 3, 255, 256, 257, -1}
	if row.Chat = (&commonv1.ChatRef{Kind: kinds[rnd.IntN(len(kinds))], Id: anyID()}); rnd.IntN(20) == 0 {
		row.Chat = nil
	}
	unknown := []byte{0xa0, 0x06, 0x01} // field 100, from a newer version
	switch rnd.IntN(40) {
	case 0:
		row.ProtoReflect().SetUnknown(unknown)
	case 1:
		if row.Chat != nil {
			row.Chat.ProtoReflect().SetUnknown(unknown)
		}
	}
	return row
}

func TestRecentIDsEqualTheList(t *testing.T) {
	for _, limit := range []int{1, 2, 3, 7, 8, 9, 50, maxIDs} {
		t.Run(fmt.Sprint(limit), func(t *testing.T) {
			t.Parallel()
			rounds := 20_000 / limit
			if limit == maxIDs {
				rounds = 4
			}
			for seed := range uint64(rounds) {
				randomSteps(newIDPair(t, limit), rand.New(rand.NewPCG(seed, uint64(limit))), 20+6*limit, nil)
			}
		})
	}
}

// randomSteps uses ids of pool, or some that are made here.
func randomSteps(p *idPair, rnd *rand.Rand, steps int, pool []string) {
	p.t.Helper()
	p.step("seed of limit %d", p.s.ids.max)
	for len(pool) < 2*p.s.ids.max+2 {
		id := randomUUID(rnd)
		pool = append(pool, id)
		if rnd.IntN(4) == 0 {
			strange := strangeIDs(id)
			pool = append(pool, strange[rnd.IntN(len(strange))], strange[rnd.IntN(len(strange))])
		}
	}
	now := start
	for range steps {
		id := pool[rnd.IntN(len(pool))]
		if rnd.IntN(3) == 0 { // some are used much more often
			id = pool[rnd.IntN(1+len(pool)/8)]
		}
		now = now.Add(time.Duration(rnd.IntN(2_000_000_000) - 200_000_000)) // also back
		switch n := rnd.IntN(100); {
		case n < 50:
			p.put(id, randomRow(rnd), now)
		case n < 58:
			p.put(id, randomRow(rnd), time.Time{})
		case n < 98:
			p.ask(id)
		case n < 99:
			p.same()
		default:
			p.takeOver(now)
		}
	}
	p.same()
}

// All ids are in one chain, whatever the size of the table: the hash decides nothing but
// the place where the search begins.
func TestRecentIDsWithOneHash(t *testing.T) {
	rnd := rand.New(rand.NewPCG(1, 2))
	for _, limit := range []int{9, 100, maxIDs} {
		p := newIDPair(t, limit)
		const sizes = 2048 // more than the table ever has
		var pool []string
		for len(pool) < limit+limit/4+2 {
			var id uuid.UUID
			binary.BigEndian.PutUint64(id[:], rnd.Uint64())
			if maphash.Bytes(p.s.ids.seed, id[:])%sizes == 0 {
				pool = append(pool, id.String())
			}
		}
		for range 1 + limit/8 {
			id := ""
			for id == "" || maphash.String(p.s.ids.seed, id)%sizes != 0 {
				id = "A" + randomUUID(rnd)[1:]
			}
			pool = append(pool, id)
		}
		// Without take over, which would make another table.
		for i := range 4 * limit {
			p.put(pool[rnd.IntN(len(pool))], randomRow(rnd), start.Add(time.Duration(i)))
			p.ask(pool[rnd.IntN(len(pool))])
		}
		p.same()
		used := 0
		for _, head := range p.s.ids.heads {
			if head != 0 {
				used++
			}
		}
		if used != 1 || p.s.ids.len() != limit {
			t.Fatalf("%d chains for %d ids", used, p.s.ids.len())
		}
	}
}

// A repeat is found at every size, also right after the block has grown, and the next one
// pushes out just the one that was used longest ago.
func TestRecentIDsGrow(t *testing.T) {
	p := newIDPair(t, maxIDs)
	rnd := rand.New(rand.NewPCG(3, 4))
	var ids []string
	grown := 0
	for i := range maxIDs {
		size := cap(p.s.ids.records)
		ids = append(ids, randomUUID(rnd))
		p.put(ids[i], randomRow(rnd), start.Add(time.Duration(i)*time.Second))
		if cap(p.s.ids.records) == size {
			continue
		}
		grown++
		for _, id := range ids {
			if _, known := p.s.id(id); !known {
				t.Fatalf("id %d of %d is forgotten", slices.Index(ids, id), len(ids))
			}
			p.old.get(id)
		}
		p.same()
	}
	if grown == 0 || grown > 15 {
		t.Fatalf("grown %d times", grown)
	}
	p.ask(ids[0])
	p.put(randomUUID(rnd), &chatv1.IdRow{Seq: 1}, start)
	_, first := p.s.id(ids[0])
	_, second := p.s.id(ids[1])
	if !first || second {
		t.Fatalf("first known %v, second %v", first, second)
	}
}

func TestRecentIDsKeepTextsApart(t *testing.T) {
	const id = "a190abcd-ef01-7abc-8def-0123456789ab"
	r := newRecentIDs(100)
	all := append([]string{id}, strangeIDs(id)...)
	for i, text := range all {
		if _, known := r.get(text); known {
			t.Fatalf("%q is known before it came", text)
		}
		r.put(text, &chatv1.IdRow{Seq: int64(i + 1), SenderId: text, SenderDeviceId: text, Chat: Direct(text)}, start)
	}
	for i, text := range all {
		row, _ := r.get(text)
		if row.GetSeq() != int64(i+1) || row.SenderId != text || row.SenderDeviceId != text || row.Chat.GetId() != text {
			t.Errorf("%q: %v", text, row)
		}
	}
	if packed := len(all) - len(r.apart); packed != 3 { // id, all zeros and all ones
		t.Errorf("%d are packed", packed)
	}
}

// A field that pack does not know would get lost without a word. So each field that these
// messages have, now or later, is set once alone.
func TestRecentIDsKeepEveryField(t *testing.T) {
	check := func(name protoreflect.FullName, row *chatv1.IdRow) {
		r := newRecentIDs(10)
		r.put(alice, row, start)
		if got, _ := r.get(alice); !proto.Equal(got, row) {
			t.Errorf("%s: put %v, got %v", name, row, got)
		}
	}
	rowFields := (&chatv1.IdRow{}).ProtoReflect().Descriptor().Fields()
	for i := range rowFields.Len() {
		row := &chatv1.IdRow{}
		setField(t, row.ProtoReflect(), rowFields.Get(i))
		check(rowFields.Get(i).FullName(), row)
	}
	chatFields := (&commonv1.ChatRef{}).ProtoReflect().Descriptor().Fields()
	for i := range chatFields.Len() {
		row := &chatv1.IdRow{Chat: &commonv1.ChatRef{}}
		setField(t, row.Chat.ProtoReflect(), chatFields.Get(i))
		check(chatFields.Get(i).FullName(), row)
	}
}

// setField gives a field a value that is not its zero.
func setField(t *testing.T, m protoreflect.Message, f protoreflect.FieldDescriptor) {
	t.Helper()
	if f.IsList() || f.IsMap() {
		t.Fatalf("%s: a list or a map: extend pack and this test", f.FullName())
	}
	switch f.Kind() {
	case protoreflect.StringKind:
		m.Set(f, protoreflect.ValueOfString(bob))
	case protoreflect.Int64Kind:
		m.Set(f, protoreflect.ValueOfInt64(7))
	case protoreflect.BoolKind:
		m.Set(f, protoreflect.ValueOfBool(true))
	case protoreflect.EnumKind:
		m.Set(f, protoreflect.ValueOfEnum(1))
	case protoreflect.MessageKind:
		m.Mutable(f) // is there, and empty
	default:
		t.Fatalf("%s has the kind %s: extend pack and this test", f.FullName(), f.Kind())
	}
	if !m.Has(f) {
		t.Fatalf("%s is not set", f.FullName())
	}
}

func TestRecentIDsMemory(t *testing.T) {
	if size := reflect.TypeFor[idRecord]().Size(); size != idRecordBytes {
		t.Fatalf("a record has %d bytes", size)
	}
	r := newRecentIDs(maxIDs)
	rnd := rand.New(rand.NewPCG(5, 6))
	row := &chatv1.IdRow{SenderId: alice, SenderDeviceId: alicePhone, Chat: Direct(alice), SavedAtMs: 1, Seq: 1}
	for range 3 {
		r.put(randomUUID(rnd), row, start)
	}
	if r.bytes() > 1000 {
		t.Errorf("3 ids take %d bytes", r.bytes())
	}
	for range 2 * maxIDs {
		r.put(randomUUID(rnd), row, start)
	}
	if per := r.bytes() / maxIDs; r.len() != maxIDs || per > 101 {
		t.Errorf("%d ids take %d bytes each", r.len(), per)
	}
	known := string(appendID(nil, r.records[7].id))
	missing := randomUUID(rnd)
	for name, ask := range map[string]struct {
		id   string
		want float64
	}{"known": {known, 3}, "missing": {missing, 0}} {
		if got := testing.AllocsPerRun(100, func() { r.get(ask.id) }); got > ask.want {
			t.Errorf("a question for a %s id takes %v allocations", name, got)
		}
	}
	if got := testing.AllocsPerRun(100, func() { r.put(known, row, start) }); got > 0 {
		t.Errorf("a change takes %v allocations", got)
	}
}

func FuzzRecentIDs(f *testing.F) {
	for seed := range byte(20) {
		f.Add(seed, seed%7+1, uint64(seed))
	}
	f.Fuzz(func(t *testing.T, seed, limit byte, more uint64) {
		limit = limit%20 + 1
		randomSteps(newIDPair(t, int(limit)), rand.New(rand.NewPCG(uint64(seed), more)), 30*int(limit), nil)
	})
}

// Whatever the texts are, two different ones are two ids, and a row comes back as it was.
func FuzzIDTexts(f *testing.F) {
	id := "a190abcd-ef01-7abc-8def-0123456789ab"
	for _, text := range strangeIDs(id) {
		f.Add(id, text, text, id, int32(1), []byte{})
		f.Add(text, id, id, text, int32(2), []byte{0xa0, 0x06, 0x01})
	}
	f.Fuzz(func(t *testing.T, a, b, sender, chat string, kind int32, encodedRow []byte) {
		if key := newIDKey(a); key.exact && key.id.String() != a {
			t.Fatalf("%q would come back as %v", a, key.id)
		}
		first := &chatv1.IdRow{SenderId: sender, SenderDeviceId: b, Chat: &commonv1.ChatRef{Kind: commonv1.ChatKind(kind), Id: chat}, Seq: 1}
		second := &chatv1.IdRow{}
		if proto.Unmarshal(encodedRow, second) != nil {
			second = nil
		}
		r, old := newRecentIDs(4), newIDList(4)
		for _, put := range []struct {
			id  string
			row *chatv1.IdRow
		}{{a, first}, {b, second}, {a, second}, {b, first}, {chat, second}} {
			_, known := r.get(put.id)
			if _, want := old.get(put.id); known != want {
				t.Fatalf("%q: known %v", put.id, known)
			}
			r.put(put.id, put.row, start)
			old.put(put.id, put.row, start)
			for _, id := range []string{a, b, chat} {
				got, known := r.get(id)
				if want, wantKnown := old.get(id); known != wantKnown || !sameRow(got, want) {
					t.Fatalf("%q: %v %v, want %v %v", id, got, known, want, wantKnown)
				}
			}
		}
	})
}

// The same work for the old list and the new block, with the sizes of a real user.
type idMemory interface {
	get(string) (*chatv1.IdRow, bool)
	put(string, *chatv1.IdRow, time.Time) (time.Time, bool)
}

var idMemories = []struct {
	name string
	make func() idMemory
}{
	{"list", func() idMemory { return newIDList(maxIDs) }},
	{"block", func() idMemory { return newRecentIDs(maxIDs) }},
}

// messageRow is a row whose texts are its own, as they come from a request.
func messageRow(rnd *rand.Rand) *chatv1.IdRow {
	return &chatv1.IdRow{SenderId: randomUUID(rnd), SenderDeviceId: randomUUID(rnd), Chat: Group(randomUUID(rnd)), SavedAtMs: 1, Seq: 2}
}

func BenchmarkIDs(b *testing.B) {
	for _, m := range idMemories {
		rnd := rand.New(rand.NewPCG(1, 1))
		full, ids := m.make(), make([]string, maxIDs)
		for i := range ids {
			ids[i] = randomUUID(rnd)
			full.put(ids[i], messageRow(rnd), start)
		}
		missing := make([]string, 1024)
		for i := range missing {
			missing[i] = randomUUID(rnd)
		}
		b.Run("ask-known/"+m.name, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; b.Loop(); i++ {
				if _, known := full.get(ids[i*7%maxIDs]); !known {
					b.Fatal("forgotten")
				}
			}
		})
		b.Run("ask-missing/"+m.name, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; b.Loop(); i++ {
				if _, known := full.get(missing[i%1024]); known {
					b.Fatal("known")
				}
			}
		})
		b.Run("add-and-forget/"+m.name, func(b *testing.B) {
			b.ReportAllocs()
			row := messageRow(rnd)
			more := make([]string, 4096)
			for i := range more {
				more[i] = randomUUID(rnd)
			}
			for i := 0; b.Loop(); i++ {
				full.put(more[i%len(more)], row, start)
			}
		})
	}
}

// BenchmarkIDsAlive has what stays in memory for many users, and the processor time of a
// collection with it. Run it with -benchtime=1x.
func BenchmarkIDsAlive(b *testing.B) {
	for _, n := range []int{3, 300, maxIDs} {
		for _, m := range idMemories {
			b.Run(fmt.Sprintf("%d/%s", n, m.name), func(b *testing.B) {
				for b.Loop() {
					users := make([]idMemory, 300_000/n)
					var before, after runtime.MemStats
					runtime.GC()
					runtime.ReadMemStats(&before)
					rnd := rand.New(rand.NewPCG(1, 1))
					for range n { // one id for each user after the other, as messages come
						for u := range users {
							if users[u] == nil {
								users[u] = m.make()
							}
							users[u].put(randomUUID(rnd), messageRow(rnd), start)
						}
					}
					runtime.GC()
					runtime.ReadMemStats(&after)
					cpu := []metrics.Sample{{Name: "/cpu/classes/gc/total:cpu-seconds"}}
					metrics.Read(cpu)
					began := cpu[0].Value.Float64()
					runtime.GC()
					metrics.Read(cpu)
					b.ReportMetric(1000*(cpu[0].Value.Float64()-began), "collection-cpu-ms")
					all := float64(n * len(users))
					b.ReportMetric(float64(after.HeapAlloc-before.HeapAlloc)/all, "alive-B/id")
					b.ReportMetric(float64(after.HeapObjects-before.HeapObjects)/all, "objects/id")
					if block, ok := users[0].(*recentIDs); ok {
						b.ReportMetric(float64(block.bytes())/float64(n), "counted-B/id")
					}
					runtime.KeepAlive(users)
				}
			})
		}
	}
}
