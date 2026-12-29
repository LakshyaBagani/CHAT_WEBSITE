package golden

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
)

// Codes of version 4 of Cassandra's protocol.
const (
	opError     = 0x00
	opStartup   = 0x01
	opReady     = 0x02
	opOptions   = 0x05
	opSupported = 0x06
	opQuery     = 0x07
	opResult    = 0x08
	opPrepare   = 0x09
	opExecute   = 0x0A
	opRegister  = 0x0B
	opBatch     = 0x0D

	typeBlob    = 0x03
	typeBigint  = 0x02
	typeBoolean = 0x04
	typeInt     = 0x09
	typeUUID    = 0x0C
	typeText    = 0x0D
	typeInet    = 0x10
	typeSet     = 0x22

	noMetadata = 0x04
	morePages  = 0x02
)

// column is one value of a statement or of its result.
type column struct {
	name string
	kind uint16
}

// columns reads "name type, name type".
func columns(text string) (list []column) {
	kinds := map[string]uint16{"blob": typeBlob, "bigint": typeBigint, "boolean": typeBoolean, "int": typeInt, "uuid": typeUUID, "text": typeText}
	for part := range strings.SplitSeq(text, ", ") {
		i := strings.LastIndexByte(part, ' ')
		list = append(list, column{part[:i], kinds[part[i+1:]]})
	}
	return list
}

// statement is one that the Chat service may send.
type statement struct {
	name   string // for the recording
	cql    string // with single spaces
	values []column
	result []column
	// holds checks the condition; nil: none.
	holds func(t *tables, v values) bool
	run   func(t *tables, v values) [][][]byte
}

// values are the values of one statement, by the names of its columns.
type values struct {
	of  *statement
	raw [][]byte
}

func (v values) get(name string) []byte {
	i := slices.IndexFunc(v.of.values, func(c column) bool { return c.name == name })
	if i < 0 {
		panic(fmt.Sprintf("%s has no value %s", v.of.name, name))
	}
	return v.raw[i]
}

func (v values) text(name string) string { return string(v.get(name)) }
func (v values) int(name string) int     { return int(int32(binary.BigEndian.Uint32(v.get(name)))) }
func (v values) long(name string) int64  { return int64(binary.BigEndian.Uint64(v.get(name))) }

// tables have the rows of the keyspace.
type tables struct {
	now   time.Time
	users map[string]*rows
	hints map[int]map[string]map[int64]bool // slot, user, epoch
}

type rows struct {
	static map[string][]byte
	rows   map[rowKey]row
}

type rowKey struct{ kind, sort string }

type row struct {
	body    []byte
	expires time.Time // zero: never
}

func (t *tables) user(v values) *rows {
	id := v.text("user_id")
	if t.users[id] == nil {
		t.users[id] = &rows{static: map[string][]byte{}, rows: map[rowKey]row{}}
	}
	return t.users[id]
}

// keys returns the keys of the rows of one kind that still exist, in order.
func (t *tables) keys(r *rows, kind string) (list []string) {
	for k, row := range r.rows {
		if !row.expires.IsZero() && !row.expires.After(t.now) {
			delete(r.rows, k)
		} else if k.kind == kind {
			list = append(list, k.sort)
		}
	}
	slices.Sort(list)
	return list
}

func long(n int64) []byte { return binary.BigEndian.AppendUint64(nil, uint64(n)) }

func (r row) ttl(now time.Time) []byte {
	if r.expires.IsZero() {
		return nil
	}
	return binary.BigEndian.AppendUint32(nil, uint32(r.expires.Sub(now)/time.Second))
}

func (t *tables) put(v values, ttl int) [][][]byte {
	r := row{body: v.get("body")}
	if ttl > 0 {
		r.expires = t.now.Add(time.Duration(ttl) * time.Second)
	}
	t.user(v).rows[rowKey{v.text("kind"), v.text("sort_key")}] = r
	return nil
}

func same(a, b []byte) bool { return (a == nil) == (b == nil) && string(a) == string(b) }

const putRow = `INSERT INTO user_log (user_id, kind, sort_key, body) VALUES (?, ?, ?, ?)`

// ownedAt is the condition that every change of a log has.
func ownedAt(t *tables, v values) bool {
	static := t.user(v).static
	return same(static["owner_epoch"], v.get("if owner_epoch")) && same(static["rev"], v.get("if rev"))
}

var staticColumns = columns("owner_epoch bigint, rev bigint, log_seq bigint, last_saved_at_ms bigint, delivered_seq bigint, deleted boolean, devices_checked_at_ms bigint")

// statements are all that the service may send while the switches are off. The
// server refuses every other one.
var statements = []*statement{
	{
		name: "read static", cql: `SELECT owner_epoch, rev, log_seq, last_saved_at_ms, delivered_seq, deleted, devices_checked_at_ms FROM user_log WHERE user_id = ? LIMIT 1`,
		values: columns("user_id uuid"), result: staticColumns,
		run: func(t *tables, v values) [][][]byte {
			static := t.user(v).static
			if len(static) == 0 {
				return nil
			}
			var r [][]byte
			for _, c := range staticColumns {
				r = append(r, static[c.name])
			}
			return [][][]byte{r}
		},
	},
	{
		name: "claim", cql: `UPDATE user_log SET owner_epoch = ?, rev = ? WHERE user_id = ? IF owner_epoch = ? AND rev = ?`,
		values: columns("owner_epoch bigint, rev bigint, user_id uuid, if owner_epoch bigint, if rev bigint"),
		holds:  ownedAt,
		run: func(t *tables, v values) [][][]byte {
			static := t.user(v).static
			static["owner_epoch"], static["rev"] = v.get("owner_epoch"), v.get("rev")
			return nil
		},
	},
	{
		name: "read kind", cql: `SELECT sort_key, body FROM user_log WHERE user_id = ? AND kind = ?`,
		values: columns("user_id uuid, kind text"), result: columns("sort_key text, body blob"),
		run: func(t *tables, v values) (found [][][]byte) {
			r := t.user(v)
			for _, k := range t.keys(r, v.text("kind")) {
				found = append(found, [][]byte{[]byte(k), r.rows[rowKey{v.text("kind"), k}].body})
			}
			return found
		},
	},
	{
		name: "read newest messages", cql: `SELECT sort_key, body, TTL(body) FROM user_log WHERE user_id = ? AND kind = 'msg' AND sort_key > ? ORDER BY kind DESC, sort_key DESC LIMIT ?`,
		values: columns("user_id uuid, sort_key text, limit int"), result: columns("sort_key text, body blob, ttl int"),
		run: func(t *tables, v values) (found [][][]byte) {
			r := t.user(v)
			keys := t.keys(r, "msg")
			slices.Reverse(keys)
			for _, k := range keys {
				if m := r.rows[rowKey{"msg", k}]; k > v.text("sort_key") && len(found) < v.int("limit") {
					found = append(found, [][]byte{[]byte(k), m.body, m.ttl(t.now)})
				}
			}
			return found
		},
	},
	{
		name: "read row", cql: `SELECT body FROM user_log WHERE user_id = ? AND kind = ? AND sort_key = ?`,
		values: columns("user_id uuid, kind text, sort_key text"), result: columns("body blob"),
		run: func(t *tables, v values) [][][]byte {
			r := t.user(v)
			if !slices.Contains(t.keys(r, v.text("kind")), v.text("sort_key")) {
				return nil
			}
			return [][][]byte{{r.rows[rowKey{v.text("kind"), v.text("sort_key")}].body}}
		},
	},
	{
		name: "read messages", cql: `SELECT body FROM user_log WHERE user_id = ? AND kind = 'msg' AND sort_key > ? AND sort_key <= ? LIMIT ?`,
		values: columns("user_id uuid, after text, up to text, limit int"), result: columns("body blob"),
		run: func(t *tables, v values) (found [][][]byte) {
			r := t.user(v)
			for _, k := range t.keys(r, "msg") {
				if k > v.text("after") && k <= v.text("up to") && len(found) < v.int("limit") {
					found = append(found, [][]byte{r.rows[rowKey{"msg", k}].body})
				}
			}
			return found
		},
	},
	{
		name: "save", cql: `UPDATE user_log SET rev = ?, log_seq = ?, last_saved_at_ms = ?, delivered_seq = ?, deleted = ?, devices_checked_at_ms = ? WHERE user_id = ? IF owner_epoch = ? AND rev = ?`,
		values: columns("rev bigint, log_seq bigint, last_saved_at_ms bigint, delivered_seq bigint, deleted boolean, devices_checked_at_ms bigint, user_id uuid, if owner_epoch bigint, if rev bigint"),
		holds:  ownedAt,
		run: func(t *tables, v values) [][][]byte {
			static := t.user(v).static
			for _, c := range staticColumns[1:] {
				static[c.name] = v.get(c.name)
			}
			return nil
		},
	},
	{
		name: "put new", cql: putRow + ` IF NOT EXISTS USING TTL ?`,
		values: columns("user_id uuid, kind text, sort_key text, body blob, ttl int"),
		holds: func(t *tables, v values) bool {
			return !slices.Contains(t.keys(t.user(v), v.text("kind")), v.text("sort_key"))
		},
		run: func(t *tables, v values) [][][]byte { return t.put(v, v.int("ttl")) },
	},
	{
		name: "put for a time", cql: putRow + ` USING TTL ?`,
		values: columns("user_id uuid, kind text, sort_key text, body blob, ttl int"),
		run:    func(t *tables, v values) [][][]byte { return t.put(v, v.int("ttl")) },
	},
	{
		name: "put", cql: putRow,
		values: columns("user_id uuid, kind text, sort_key text, body blob"),
		run:    func(t *tables, v values) [][][]byte { return t.put(v, 0) },
	},
	{
		name: "delete row", cql: `DELETE FROM user_log WHERE user_id = ? AND kind = ? AND sort_key = ?`,
		values: columns("user_id uuid, kind text, sort_key text"),
		run: func(t *tables, v values) [][][]byte {
			delete(t.user(v).rows, rowKey{v.text("kind"), v.text("sort_key")})
			return nil
		},
	},
	{
		name: "delete messages", cql: `DELETE FROM user_log WHERE user_id = ? AND kind = 'msg' AND sort_key <= ?`,
		values: columns("user_id uuid, sort_key text"),
		run: func(t *tables, v values) [][][]byte {
			r := t.user(v)
			for _, k := range t.keys(r, "msg") {
				if k <= v.text("sort_key") {
					delete(r.rows, rowKey{"msg", k})
				}
			}
			return nil
		},
	},
	{
		name: "delete kind", cql: `DELETE FROM user_log WHERE user_id = ? AND kind = ?`,
		values: columns("user_id uuid, kind text"),
		run: func(t *tables, v values) [][][]byte {
			r := t.user(v)
			for _, k := range t.keys(r, v.text("kind")) {
				delete(r.rows, rowKey{v.text("kind"), k})
			}
			return nil
		},
	},
	{
		name: "put hint", cql: `INSERT INTO task_hints (slot, user_id, epoch) VALUES (?, ?, ?)`,
		values: columns("slot int, user_id uuid, epoch bigint"),
		run: func(t *tables, v values) [][][]byte {
			slot, user := v.int("slot"), v.text("user_id")
			if t.hints[slot] == nil {
				t.hints[slot] = map[string]map[int64]bool{}
			}
			if t.hints[slot][user] == nil {
				t.hints[slot][user] = map[int64]bool{}
			}
			t.hints[slot][user][v.long("epoch")] = true
			return nil
		},
	},
	{
		name: "delete hints", cql: `DELETE FROM task_hints WHERE slot = ? AND user_id = ? AND epoch <= ?`,
		values: columns("slot int, user_id uuid, epoch bigint"),
		run: func(t *tables, v values) [][][]byte {
			epochs := t.hints[v.int("slot")][v.text("user_id")]
			for epoch := range epochs {
				if epoch <= v.long("epoch") {
					delete(epochs, epoch)
				}
			}
			return nil
		},
	},
	{
		name: "read hints", cql: `SELECT user_id FROM task_hints WHERE slot = ?`,
		values: columns("slot int"), result: columns("user_id uuid"),
		run: func(t *tables, v values) (found [][][]byte) {
			users := t.hints[v.int("slot")]
			var ids []string
			for id := range users {
				ids = append(ids, id)
			}
			slices.Sort(ids)
			for _, id := range ids {
				for range users[id] {
					found = append(found, [][]byte{[]byte(id)})
				}
			}
			return found
		},
	},
}

// cqlServer speaks as much of Cassandra's protocol as the driver needs, and
// notes every request with its statements, values and options. So the real store
// runs in these tests, and what is recorded is what Cassandra would get.
type cqlServer struct {
	t     *testing.T
	names *names
	l     net.Listener
	wg    sync.WaitGroup

	mu       sync.Mutex
	conns    map[net.Conn]bool
	tables   tables
	seen     []string          // requests since begin
	prepared map[string]string // text by name of the statement
}

func newCQLServer(t *testing.T, n *names) *cqlServer {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := &cqlServer{t: t, names: n, l: l, conns: map[net.Conn]bool{}, prepared: map[string]string{},
		tables: tables{users: map[string]*rows{}, hints: map[int]map[string]map[int64]bool{}}}
	s.wg.Go(func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			s.mu.Lock()
			s.conns[c] = true
			s.mu.Unlock()
			s.wg.Go(func() { s.serve(c) })
		}
	})
	return s
}

func (s *cqlServer) close() {
	_ = s.l.Close()
	s.mu.Lock()
	for c := range s.conns {
		_ = c.Close()
	}
	s.mu.Unlock()
	s.wg.Wait()
}

// begin sets the time and forgets the requests before this one.
func (s *cqlServer) begin(now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.tables.now, s.seen = now, nil
}

// end returns the requests since begin.
func (s *cqlServer) end() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.seen
}

// input reads a request. It panics when a request is too short: the test fails.
type input []byte

func (i *input) take(n int) []byte { b := (*i)[:n]; *i = (*i)[n:]; return b }
func (i *input) byte() byte        { return i.take(1)[0] }
func (i *input) short() int        { return int(binary.BigEndian.Uint16(i.take(2))) }
func (i *input) int() int          { return int(int32(binary.BigEndian.Uint32(i.take(4)))) }
func (i *input) string() string    { return string(i.take(i.short())) }
func (i *input) longString() string {
	return string(i.take(i.int()))
}

func (i *input) bytes() []byte {
	n := i.int()
	if n < 0 {
		return nil
	}
	return append([]byte{}, i.take(n)...)
}

type output []byte

func (o *output) short(n int)     { *o = binary.BigEndian.AppendUint16(*o, uint16(n)) }
func (o *output) int(n int)       { *o = binary.BigEndian.AppendUint32(*o, uint32(int32(n))) }
func (o *output) string(s string) { o.short(len(s)); *o = append(*o, s...) }
func (o *output) bytes(b []byte) {
	if b == nil {
		o.int(-1)
		return
	}
	o.int(len(b))
	*o = append(*o, b...)
}

func (s *cqlServer) serve(c net.Conn) {
	defer c.Close()
	var head [9]byte
	for {
		if _, err := io.ReadFull(c, head[:]); err != nil {
			return
		}
		body := make(input, binary.BigEndian.Uint32(head[5:]))
		if _, err := io.ReadFull(c, body); err != nil {
			return
		}
		op, answer := s.answer(head[0]&0x7f, head[4], body)
		reply := append(output{0x84, 0, head[2], head[3], op}, 0, 0, 0, 0)
		binary.BigEndian.PutUint32(reply[5:], uint32(len(answer)))
		if _, err := c.Write(append(reply, answer...)); err != nil {
			return
		}
	}
}

func refuse(code int, text string) (byte, output) {
	var o output
	o.int(code)
	o.string(text)
	return opError, o
}

func (s *cqlServer) answer(version, op byte, in input) (byte, output) {
	var o output
	if version != 4 {
		return refuse(0x000A, "Invalid or unsupported protocol version; supported versions are (3/v3, 4/v4)")
	}
	switch op {
	case opOptions:
		o.short(0)
		return opSupported, o
	case opStartup, opRegister:
		return opReady, o
	case opQuery:
		return s.query(in.longString())
	case opPrepare:
		return s.prepare(in.longString())
	case opExecute:
		return s.execute(in)
	case opBatch:
		return s.batch(in)
	}
	return refuse(0x000A, "unknown request")
}

// query answers what the driver asks when it connects.
func (s *cqlServer) query(cql string) (byte, output) {
	var o output
	id := []byte("0123456789abcdef")
	id[6], id[8] = 0x40, 0x80
	switch {
	case strings.HasPrefix(cql, "USE "):
		o.int(3)
		o.string("chat")
		return opResult, o
	case strings.HasPrefix(cql, "SELECT schema_version FROM system.local"):
		return opResult, resultRows([]column{{"schema_version", typeUUID}}, [][][]byte{{id}}, false, nil)
	case strings.Contains(cql, "FROM system.local"):
		tokens := output{}
		tokens.int(1)
		tokens.bytes([]byte("0"))
		return opResult, resultRows([]column{
			{"key", typeText}, {"host_id", typeUUID}, {"release_version", typeText}, {"data_center", typeText}, {"rack", typeText},
			{"partitioner", typeText}, {"schema_version", typeUUID}, {"rpc_address", typeInet}, {"broadcast_address", typeInet}, {"tokens", typeSet},
		}, [][][]byte{{
			[]byte("local"), id, []byte("5.0.9"), []byte("dc1"), []byte("r1"),
			[]byte("org.apache.cassandra.dht.Murmur3Partitioner"), id, {127, 0, 0, 1}, {127, 0, 0, 1}, tokens,
		}}, false, nil)
	case strings.Contains(cql, "FROM system.peers"):
		return opResult, resultRows([]column{{"peer", typeInet}}, nil, false, nil)
	}
	return refuse(0x2200, "a statement that this server does not know: "+cql)
}

func (s *cqlServer) prepare(cql string) (byte, output) {
	i := slices.IndexFunc(statements, func(k *statement) bool { return k.cql == strings.Join(strings.Fields(cql), " ") })
	if i < 0 {
		if !strings.Contains(cql, "system_schema.") { // the driver asks for the schema, and can do without it
			s.mu.Lock()
			s.seen = append(s.seen, "UNKNOWN STATEMENT "+cql)
			s.mu.Unlock()
		}
		return refuse(0x2200, "a statement that this server does not know: "+cql)
	}
	k := statements[i]
	s.mu.Lock()
	s.prepared[k.name] = cql
	s.mu.Unlock()
	var o output
	o.int(4)
	o.string(k.name) // the id
	o.int(1)         // one table for all columns
	o.int(len(k.values))
	o.int(0) // the columns of the key: only for clusters of more than one node
	o.string("chat")
	o.string("table")
	describe(&o, k.values)
	if len(k.result) == 0 {
		o.int(noMetadata)
		o.int(0)
		return opResult, o
	}
	o.int(1)
	o.int(len(k.result))
	o.string("chat")
	o.string("table")
	describe(&o, k.result)
	return opResult, o
}

func describe(o *output, list []column) {
	for _, c := range list {
		o.string(c.name)
		o.short(int(c.kind))
		if c.kind == typeSet {
			o.short(typeText)
		}
	}
}

func resultRows(list []column, found [][][]byte, skip bool, next []byte) output {
	var o output
	o.int(2)
	flags := 1
	if skip {
		flags = noMetadata
	}
	if next != nil {
		flags |= morePages
	}
	o.int(flags)
	o.int(len(list))
	if next != nil {
		o.bytes(next)
	}
	if !skip {
		o.string("chat")
		o.string("table")
		describe(&o, list)
	}
	o.int(len(found))
	for _, r := range found {
		for _, v := range r {
			o.bytes(v)
		}
	}
	return o
}

func find(id string) *statement {
	i := slices.IndexFunc(statements, func(k *statement) bool { return k.name == id })
	return statements[i]
}

var consistencies = map[int]string{1: "ONE", 4: "QUORUM", 6: "LOCAL_QUORUM", 8: "SERIAL", 9: "LOCAL_SERIAL"}

// usualOptions are not written down again and again.
const usualOptions = "LOCAL_QUORUM, serial LOCAL_SERIAL, page 200, with a timestamp"

func (s *cqlServer) execute(in input) (byte, output) {
	k := find(in.string())
	consistency, flags := in.short(), in.byte()
	v := values{of: k}
	if flags&0x01 != 0 {
		for range in.short() {
			v.raw = append(v.raw, in.bytes())
		}
	}
	size, from, serial, timestamp := 0, 0, 0, false
	if flags&0x04 != 0 {
		size = in.int()
	}
	if flags&0x08 != 0 {
		from = int(binary.BigEndian.Uint32(in.bytes()))
	}
	if flags&0x10 != 0 {
		serial = in.short()
	}
	if flags&0x20 != 0 {
		in.take(8)
		timestamp = true
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	applied := k.holds == nil || k.holds(&s.tables, v)
	var found [][][]byte
	if applied {
		found = k.run(&s.tables, v)
	}
	options := fmt.Sprintf("%s, serial %s, page %d", consistencies[consistency], consistencies[serial], size)
	if from > 0 {
		options += fmt.Sprintf(" from %d", from)
	}
	if timestamp {
		options += ", with a timestamp"
	}
	note := k.name + " " + s.names.values(v)
	if options != usualOptions {
		note = fmt.Sprintf("%s (%s) %s", k.name, options, s.names.values(v))
	}
	switch {
	case k.holds != nil:
		s.seen = append(s.seen, fmt.Sprintf("%s -> applied %t", note, applied))
		return opResult, appliedRows(applied)
	case k.result == nil:
		s.seen = append(s.seen, note)
		var o output
		o.int(1)
		return opResult, o
	}
	found = found[min(from, len(found)):]
	var next []byte
	if size > 0 && len(found) > size {
		found, next = found[:size], binary.BigEndian.AppendUint32(nil, uint32(from+size))
	}
	s.seen = append(s.seen, fmt.Sprintf("%s -> %d rows", note, len(found)))
	return opResult, resultRows(k.result, found, flags&0x02 != 0, next)
}

func appliedRows(applied bool) output {
	b := byte(0)
	if applied {
		b = 1
	}
	return resultRows([]column{{"[applied]", typeBoolean}}, [][][]byte{{{b}}}, false, nil)
}

func (s *cqlServer) batch(in input) (byte, output) {
	kind := map[byte]string{0: "logged", 1: "unlogged", 2: "counter"}[in.byte()]
	var list []values
	for range in.short() {
		if in.byte() != 1 {
			return refuse(0x2200, "a statement that was not prepared")
		}
		v := values{of: find(in.string())}
		for range in.short() {
			v.raw = append(v.raw, in.bytes())
		}
		list = append(list, v)
	}
	consistency, flags := in.short(), in.byte()
	serial, timestamp := 0, ""
	if flags&0x10 != 0 {
		serial = in.short()
	}
	if flags&0x20 != 0 {
		timestamp = ", with a timestamp"
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	conditional, applied := false, true
	for _, v := range list {
		if v.of.holds != nil {
			conditional = true
			applied = applied && v.of.holds(&s.tables, v)
		}
	}
	var lines []string
	for _, v := range list {
		if applied {
			v.of.run(&s.tables, v)
		}
		lines = append(lines, "  "+v.of.name+" "+s.names.values(v))
	}
	head := fmt.Sprintf("%s batch (%s, serial %s%s)", kind, consistencies[consistency], consistencies[serial], timestamp)
	if !conditional {
		s.seen = append(append(s.seen, head), inOrder(lines)...)
		var o output
		o.int(1)
		return opResult, o
	}
	s.seen = append(append(s.seen, fmt.Sprintf("%s -> applied %t", head, applied)), inOrder(lines)...)
	return opResult, appliedRows(applied)
}

// inOrder sorts neighbours whose order comes from a map, and has no meaning: the
// rows of several devices, and the finished tasks.
func inOrder(lines []string) []string {
	for _, prefix := range []string{"  put [user_id=", "  delete row [user_id="} {
		for i := 0; i < len(lines); i++ {
			end := i
			for end < len(lines) && strings.HasPrefix(lines[end], prefix) &&
				(prefix != "  put [user_id=" || strings.Contains(lines[end], " kind=dev ")) {
				end++
			}
			if end > i {
				slices.Sort(lines[i:end])
				i = end
			}
		}
	}
	return lines
}

// values writes the values of a statement.
func (n *names) values(v values) string {
	if len(v.raw) != len(v.of.values) {
		return fmt.Sprintf("%d values", len(v.raw))
	}
	var parts []string
	kind := ""
	for i, c := range v.of.values {
		text := "null"
		if raw := v.raw[i]; raw != nil {
			switch c.kind {
			case typeUUID:
				text = n.uuid(raw)
			case typeBigint:
				text = n.number(c.name, int64(binary.BigEndian.Uint64(raw)))
			case typeInt:
				text = fmt.Sprint(int32(binary.BigEndian.Uint32(raw)))
			case typeBoolean:
				text = fmt.Sprint(raw[0] != 0)
			case typeText:
				text = n.replace(string(raw))
			case typeBlob:
				text = n.body(kind, raw)
			}
			if c.name == "kind" {
				kind = string(raw)
			}
		}
		parts = append(parts, c.name+"="+text)
	}
	return "[" + strings.Join(parts, " ") + "]"
}

// body writes what a row contains, and the sum of its bytes.
func (n *names) body(kind string, raw []byte) string {
	m, err := userlog.NewBody(userlog.Kind(kind))
	if err == nil {
		err = proto.Unmarshal(raw, m)
	}
	if err != nil {
		return fmt.Sprintf("%x (%v)", raw, err)
	}
	return n.text(m) + n.sum(raw)
}

// sum identifies bytes. Bytes with a time that depends on a random wait have none.
func (n *names) sum(raw []byte) string {
	if n.isFuzzy() {
		return ""
	}
	return fmt.Sprintf(" #%x", sha256.Sum256(raw))[:10]
}
