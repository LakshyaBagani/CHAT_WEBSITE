//go:build integration

package integration

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	gocql "github.com/apache/cassandra-gocql-driver/v2"
	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/protobuf/proto"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/actor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/cassandra"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/metrics"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/testkit"
)

// logUser is a user whose log the pieces write. Only one call has it at a time.
type logUser struct {
	id       userlog.UserID
	rev, seq int64
}

// piece is one kind of call to Cassandra, made at a steady rate.
type piece struct {
	Name  string
	Rate  int // calls a second
	Users int // that one call needs
	call  func(ctx context.Context, users []*logUser) error
}

const (
	pieceHold  = 30 * time.Second
	pieceUsers = 3000
)

// TestPieces measures what one call of a kind costs the three Cassandra servers.
// There are no Chat servers. The writes go through the store of the service, with
// rows like those of the mixed traffic. PIECES is the number of rounds; every
// second one plays the pieces backwards. PIECES_ONLY="nothing;heavy usual" takes
// only these. All tables are flushed at both ends of a piece, so that it also pays
// for its flush. The raw counters go to COMPARE_DIR; pieces.py makes the table.
func TestPieces(t *testing.T) {
	rounds, _ := strconv.Atoi(os.Getenv("PIECES"))
	if rounds == 0 {
		t.Skip("set PIECES to the number of rounds")
	}
	c := &cluster{t: t, installation: installation{copies: 3, quick: true}}
	c.cassandra = testkit.CassandraNodes(t, 3)
	c.cassandraAddr = c.cassandra[0].Addr
	c.connectCassandra()
	c.createKeyspace()
	for _, file := range must[[]string](t)(filepath.Glob("../../migrations/*.cql")) {
		for statement := range strings.SplitSeq(withoutComments(string(must[[]byte](t)(os.ReadFile(file)))), ";") {
			if statement = strings.TrimSpace(statement); statement != "" {
				statement = strings.Replace(statement, "CREATE TABLE IF NOT EXISTS ", "CREATE TABLE IF NOT EXISTS "+keyspace+".", 1)
				check(t, c.db.Query(statement).ExecContext(t.Context()))
			}
		}
	}
	noMeasure := func(context.Context, string, string) func(error) { return func(error) {} }
	store := must[*cassandra.Store](t)(cassandra.Open([]string{c.cassandraAddr}, keyspace, 256, noMeasure, metrics.New(prometheus.NewRegistry())))
	t.Cleanup(store.Close)

	free := make(chan *logUser, pieceUsers)
	var wg sync.WaitGroup
	some := make(chan struct{}, 32)
	for range pieceUsers {
		some <- struct{}{}
		wg.Go(func() {
			defer func() { <-some }()
			p := &logUser{id: userlog.UserID(uuid.New()), seq: 1}
			claimed, err := store.Claim(t.Context(), p.id, 1, actor.ClaimOptions{})
			if err != nil {
				t.Error(err)
			}
			p.rev = claimed.Rev
			free <- p
		})
	}
	wg.Wait()

	pieces := kindsOfCalls(store, c)
	if only := os.Getenv("PIECES_ONLY"); only != "" {
		pieces = slices.DeleteFunc(pieces, func(p piece) bool { return !slices.Contains(strings.Split(only, ";"), p.Name) })
	}
	if len(pieces) == 0 || t.Failed() {
		t.Fatal("nothing to measure")
	}
	var nodes []node
	for i, n := range c.cassandra {
		nodes = append(nodes, node{name: fmt.Sprintf("cassandra-%d", i+1), id: containerID(t, n.Addr)})
	}
	dir := filepath.Join(os.Getenv("COMPARE_DIR"), time.Now().Format("0102-1504"))
	check(t, os.MkdirAll(dir, 0o755))
	settings(t, c.db, dir)
	out := must[*os.File](t)(os.Create(filepath.Join(dir, "pieces.jsonl")))
	t.Cleanup(func() { check(t, out.Close()) })

	warm := 4 * time.Minute // Java compiles what runs often
	if os.Getenv("COMPARE_SHORT") != "" {
		warm = 10 * time.Second
	}
	for _, p := range pieces {
		c.awake(t.Context())
		calls, failed, _ := p.play(t.Context(), free, max(p.Rate/2, 1), warm/time.Duration(len(pieces)))
		t.Logf("warm up | %s | %d calls, %d failed", p.Name, calls, failed)
	}
	for round := range rounds {
		order := slices.Clone(pieces)
		if round%2 == 1 {
			slices.Reverse(order)
		}
		for _, p := range order {
			c.awake(t.Context())
			atAll(t, nodes, "nodetool flush")
			time.Sleep(3 * time.Second)
			before, began := atAll(t, nodes, counters), time.Now()
			calls, failed, took := p.play(t.Context(), free, p.Rate, pieceHold)
			atAll(t, nodes, "nodetool flush")
			time.Sleep(4 * time.Second) // the compaction that follows
			after, seconds := atAll(t, nodes, counters), time.Since(began).Seconds()
			slices.Sort(took)
			at := func(share float64) float64 {
				if len(took) == 0 {
					return 0
				}
				return float64(took[int(share*float64(len(took)-1))].Microseconds()) / 1000
			}
			line := map[string]any{"round": round + 1, "piece": p.Name, "rate": p.Rate, "calls": calls, "failed": failed,
				"p50": at(.5), "p99": at(.99), "seconds": seconds, "before": before, "after": after}
			_, err := out.Write(append(must[[]byte](t)(json.Marshal(line)), '\n'))
			check(t, err)
			t.Logf("%d | %s | %d calls, %d failed, p50 %.1f ms, p99 %.1f ms", round+1, p.Name, calls, failed, at(.5), at(.99))
		}
	}
}

// settings saves the settings of the first server: the proof of what was measured.
func settings(t *testing.T, db *gocql.Session, dir string) {
	t.Helper()
	all := map[string]string{}
	iter := db.Query(`SELECT name, value FROM system_views.settings`).IterContext(t.Context())
	for name, value := "", ""; iter.Scan(&name, &value); value = "" {
		all[name] = value
	}
	check(t, iter.Close())
	check(t, os.WriteFile(filepath.Join(dir, "settings.json"), must[[]byte](t)(json.MarshalIndent(all, "", " ")), 0o644))
	t.Logf("paxos_variant %s, commitlog_sync %s, commitlog_disk_access_mode %s, memtable_allocation_type %s, memtable %s",
		all["paxos_variant"], all["commitlog_sync"], all["commitlog_disk_access_mode"], all["memtable_allocation_type"], all["memtable"])
}

func withoutComments(text string) string {
	lines := slices.DeleteFunc(strings.Split(text, "\n"), func(l string) bool { return strings.HasPrefix(strings.TrimSpace(l), "--") })
	return strings.Join(lines, "\n")
}

// atAll runs a command in all containers at once, and returns what each one printed.
func atAll(t *testing.T, nodes []node, command string) map[string]string {
	t.Helper()
	outs := make([]string, len(nodes))
	var wg sync.WaitGroup
	for i, n := range nodes {
		wg.Go(func() {
			out, err := exec.Command("docker", "exec", n.id, "bash", "-c", command).Output()
			if err != nil {
				t.Errorf("%s: %s: %v", n.name, command, err)
			}
			outs[i] = string(out)
		})
	}
	wg.Wait()
	all := map[string]string{}
	for i, n := range nodes {
		all[n.name] = outs[i]
	}
	return all
}

// play makes calls at a steady rate and waits for the last one.
func (p piece) play(ctx context.Context, free chan *logUser, rate int, hold time.Duration) (calls, failed int, took []time.Duration) {
	var first error
	defer func() {
		if first != nil {
			fmt.Printf("%s: the first error: %v\n", p.Name, first)
		}
	}()
	if p.call == nil {
		time.Sleep(hold)
		return 0, 0, nil
	}
	var wg sync.WaitGroup
	var mu sync.Mutex
	open := make(chan struct{}, 512)
	began := time.Now()
	for i := range int(float64(rate) * hold.Seconds()) {
		time.Sleep(time.Until(began.Add(time.Duration(i) * time.Second / time.Duration(rate))))
		open <- struct{}{}
		users := make([]*logUser, p.Users)
		for u := range users {
			users[u] = <-free
		}
		wg.Go(func() {
			start := time.Now()
			err := p.call(ctx, users)
			spent := time.Since(start)
			for _, u := range users {
				free <- u
			}
			<-open
			mu.Lock()
			defer mu.Unlock()
			calls++
			took = append(took, spent)
			if err != nil {
				failed++
				first = cmp.Or(first, err)
			}
		})
	}
	wg.Wait()
	return calls, failed, took
}

// kindsOfCalls are the pieces. The usual plain write is one of four, with the shares
// that they have in the mixed traffic: a copy of a group message, an ack, "read", and
// ticks for a sender. Together they have 4 puts and 1 delete in 3 tables, like
// the measured ones.
func kindsOfCalls(store *cassandra.Store, c *cluster) []piece {
	const ttl = 30 * 24 * time.Hour
	entry := func(p *logUser, size int) *chatv1.LogEntry {
		id, from := uuid.NewString(), uuid.NewString()
		return &chatv1.LogEntry{EntryId: id, Seq: p.seq, Body: &chatv1.LogEntry_Message{Message: &chatv1.Message{
			MessageId: id, SenderId: from, SenderDeviceId: uuid.NewString(), Chat: userlog.Direct(from), SavedAtMs: time.Now().UnixMilli(),
			Content: &chatv1.Content{Kind: &chatv1.Content_Text{Text: &chatv1.Text{Text: strings.Repeat("x", size)}}},
		}}}
	}
	key := func(seq int64) string { return userlog.SeqKey(seq) + "-0" }
	task := func(p *logUser) userlog.PlainTask {
		return userlog.PlainTask{Key: key(p.seq), Row: &chatv1.TaskRow{Trace: map[string]string{"traceparent": strings.Repeat("0", 180)}}}
	}
	id := func(p *logUser) userlog.IDRow {
		from := uuid.NewString()
		return userlog.IDRow{ID: uuid.NewString(), Row: &chatv1.IdRow{SenderId: from, SenderDeviceId: uuid.NewString(), Chat: userlog.Direct(from), SavedAtMs: time.Now().UnixMilli(), Seq: p.seq}}
	}
	numbers := func(p *logUser, works ...userlog.Work) map[userlog.Work]int64 {
		m := map[userlog.Work]int64{}
		for _, w := range works {
			m[w] = p.seq
		}
		return m
	}
	entries := func(p *logUser, size int) []*chatv1.LogEntry { return []*chatv1.LogEntry{entry(p, size)} }
	device := func(p *logUser) map[string]int64 { return map[string]int64{"phone": p.seq} }

	plain := func(w func(p *logUser) userlog.PlainWrite) func(context.Context, []*logUser) error {
		return func(ctx context.Context, users []*logUser) error {
			p := users[0]
			p.seq++
			return store.WritePlain(ctx, p.id, w(p))
		}
	}
	usual := plain(func(p *logUser) userlog.PlainWrite {
		switch n := rand.IntN(100); {
		case n < 32: // a copy of a group message, with its notification
			return userlog.PlainWrite{Entries: entries(p, 100), Tasks: []userlog.PlainTask{task(p)}, Finished: numbers(p, userlog.WorkIDs, userlog.WorkReal)}
		case n < 65: // an ack
			return userlog.PlainWrite{Confirmed: device(p), Finished: numbers(p, userlog.WorkDelivered, userlog.WorkPush), DeleteTasksTo: key(p.seq - 1), DeleteEntriesTo: p.seq - 1}
		case n < 83: // "read"
			return userlog.PlainWrite{Entries: entries(p, 20), Tasks: []userlog.PlainTask{task(p)}, Finished: numbers(p, userlog.WorkIDs, userlog.WorkReal, userlog.WorkReceipts), DeleteEntriesTo: p.seq - 1}
		default: // ticks for a sender
			return userlog.PlainWrite{Entries: entries(p, 20), IDs: []userlog.IDRow{id(p)}, Finished: numbers(p, userlog.WorkIDs, userlog.WorkReal, userlog.WorkDelivered)}
		}
	})
	heavy := func(b func(p *logUser) *userlog.Batch) func(context.Context, []*logUser) error {
		return func(ctx context.Context, users []*logUser) error {
			p := users[0]
			p.seq++
			batch := b(p)
			batch.FromRev, batch.ToRev = p.rev, p.rev+1
			batch.Static = userlog.Static{LogSeq: p.seq, LastSavedAtMs: time.Now().UnixMilli(), DeliveredSeq: p.seq - 1, DevicesCheckedAtMs: 1}
			err := store.Write(ctx, p.id, 1, batch)
			if err == nil {
				p.rev++
			}
			return err
		}
	}
	rows := func(p *logUser) *userlog.Batch {
		e, i := entry(p, 100), id(p)
		row := func(kind userlog.Kind, sort string) userlog.RowKey { return userlog.RowKey{Kind: kind, Sort: sort} }
		return &userlog.Batch{
			Puts: []userlog.Row{
				{RowKey: row(userlog.KindMessage, userlog.SeqKey(p.seq)), Body: e, TTL: ttl},
				{RowKey: row(userlog.KindID, i.ID), Body: i.Row, TTL: ttl, OnlyIfNew: true},
				{RowKey: row(userlog.KindLast, "phone of a sender and a chat"), Body: &chatv1.LastRow{MessageId: i.ID, SavedAtMs: i.Row.SavedAtMs}, TTL: ttl},
				{RowKey: row(userlog.KindTask, key(p.seq)), Body: task(p).Row},
				{RowKey: row(userlog.KindTask, userlog.SeqKey(p.seq)+"-1"), Body: task(p).Row},
			},
			Deletes: []userlog.RowKey{row(userlog.KindTask, key(p.seq-1)), row(userlog.KindTask, userlog.SeqKey(p.seq-1)+"-1")},
		}
	}
	const log = keyspace + ".user_log"
	without := func(ctx context.Context, users []*logUser) error {
		p := users[0]
		p.seq++
		other := p.id // these rows are not for a log that the heavy writes use
		other[0] ^= 0xff
		b, r := c.db.Batch(gocql.UnloggedBatch), rows(p)
		b.Query(`UPDATE `+log+` SET rev = ?, log_seq = ?, last_saved_at_ms = ?, delivered_seq = ?, deleted = ?, devices_checked_at_ms = ? WHERE user_id = ?`,
			p.seq, p.seq, time.Now().UnixMilli(), p.seq-1, false, int64(1), gocql.UUID(other))
		for _, put := range r.Puts {
			body, err := proto.Marshal(put.Body)
			if err != nil {
				return err
			}
			if put.TTL > 0 {
				b.Query(`INSERT INTO `+log+` (user_id, kind, sort_key, body) VALUES (?, ?, ?, ?) USING TTL ?`, gocql.UUID(other), string(put.Kind), put.Sort, body, int(put.TTL/time.Second))
			} else {
				b.Query(`INSERT INTO `+log+` (user_id, kind, sort_key, body) VALUES (?, ?, ?, ?)`, gocql.UUID(other), string(put.Kind), put.Sort, body)
			}
		}
		for _, k := range r.Deletes {
			b.Query(`DELETE FROM `+log+` WHERE user_id = ? AND kind = ? AND sort_key = ?`, gocql.UUID(other), string(k.Kind), k.Sort)
		}
		return b.ExecContext(ctx)
	}
	together := func(ctx context.Context, users []*logUser) error {
		b := c.db.Batch(gocql.UnloggedBatch)
		for _, p := range users {
			p.seq++
			body, err := proto.Marshal(entry(p, 100))
			if err != nil {
				return err
			}
			b.Query(`INSERT INTO `+keyspace+`.user_entries (user_id, seq, body) VALUES (?, ?, ?) USING TTL ?`, gocql.UUID(p.id), p.seq, body, int(ttl/time.Second))
		}
		return b.ExecContext(ctx)
	}
	slot := func(ctx context.Context, _ []*logUser) error {
		return c.db.Query(`SELECT user_id FROM `+keyspace+`.task_hints WHERE slot = ?`, rand.IntN(1024)).IterContext(ctx).Close()
	}

	five := []userlog.Work{userlog.WorkIDs, userlog.WorkReal, userlog.WorkDelivered, userlog.WorkPush, userlog.WorkReceipts}
	return []piece{
		{Name: "nothing"},
		{"plain usual", 1200, 1, usual},
		{"plain usual, slow", 300, 1, usual},
		{"plain, one entry", 1200, 1, plain(func(p *logUser) userlog.PlainWrite { return userlog.PlainWrite{Entries: entries(p, 100)} })},
		{"plain, one entry of 2 KB", 1200, 1, plain(func(p *logUser) userlog.PlainWrite { return userlog.PlainWrite{Entries: entries(p, 2048)} })},
		{"plain, one number", 1200, 1, plain(func(p *logUser) userlog.PlainWrite { return userlog.PlainWrite{Finished: numbers(p, userlog.WorkIDs)} })},
		{"plain, five numbers", 1200, 1, plain(func(p *logUser) userlog.PlainWrite { return userlog.PlainWrite{Finished: numbers(p, five...)} })},
		{"plain, five tables", 1200, 1, plain(func(p *logUser) userlog.PlainWrite {
			return userlog.PlainWrite{Entries: entries(p, 100), Tasks: []userlog.PlainTask{task(p)}, IDs: []userlog.IDRow{id(p)}, Finished: numbers(p, userlog.WorkIDs), Confirmed: device(p)}
		})},
		{"plain, one delete", 1200, 1, plain(func(p *logUser) userlog.PlainWrite { return userlog.PlainWrite{DeleteEntriesTo: p.seq - 1} })},
		{"heavy usual", 160, 1, heavy(rows)},
		{"heavy usual, slow", 40, 1, heavy(rows)},
		{"heavy, smallest", 160, 1, heavy(func(*logUser) *userlog.Batch { return &userlog.Batch{} })},
		{"heavy without its condition", 480, 1, without},
		{"five users in one batch", 240, 5, together},
		{"read of a slot", 480, 0, slot},
		{Name: "nothing again"},
	}
}
