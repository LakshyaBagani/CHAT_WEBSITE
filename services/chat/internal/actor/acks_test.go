package actor_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"

	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	userv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/user/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/ackbatch"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/actor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/metrics"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/metricstest"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
)

// Tests of the shared batcher with real actors, and with stores in memory. Those
// with a number belong to the scenarios 31 to 36 and to the cases Q01 to Q08.

// production has the limits that were asked for.
var production = ackbatch.Config{Acks: 512, Delay: 200 * time.Millisecond, Bytes: 64 << 20, Writes: 64}

// person is a user with a phone and messages that it has not confirmed.
type person struct {
	user     userlog.UserID
	phone    userlog.DeviceID
	messages []string // ids, seq 1 and up
	senders  []string
}

func (p person) ack(seq int64) actor.Ack { return actor.Ack{Device: p.phone, Seq: seq} }

// batching is a world whose server has the batcher.
type batching struct {
	*world
	o      *others
	c      ackbatch.Config
	reg    *prometheus.Registry
	acks   *ackbatch.Scheduler
	m      *metrics.Metrics
	plain  func(do func() error) error // instead of a plain write; nil: it takes no time
	writes int                         // plain writes that were tried
	now    int                         // that are on their way
	most   int                         // of now
}

func batched(t *testing.T, c ackbatch.Config, test func(t *testing.T, w *batching)) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		w := &batching{world: newWorld(t, userlog.Split{Read: true, Receipts: true, Tasks: true, Progress: true, Journal: true}),
			o: newOthers(), c: c, reg: prometheus.NewRegistry()}
		w.store.Around = w.around
		w.m = metrics.New(w.reg)
		w.m.Acks = metrics.NewAcks(w.reg)
		w.acks = ackbatch.New(c, time.Now, w.m.Acks)
		metrics.WatchAcks(w.reg, w.acks.Load)
		ctx, stop := context.WithCancel(context.Background())
		var timer sync.WaitGroup
		timer.Go(func() { _ = w.acks.Run(ctx) })
		test(t, w)
		stop()
		timer.Wait()
	})
}

func (w *batching) around(operation string, do func() error) error {
	if operation != "write_plain" {
		return do()
	}
	w.mu.Lock()
	w.writes++
	w.now++
	w.most = max(w.most, w.now)
	instead := w.plain
	w.mu.Unlock()
	defer w.set(func() { w.now-- })
	if instead != nil {
		return instead(do)
	}
	return do()
}

func (w *batching) tried() int { w.mu.Lock(); defer w.mu.Unlock(); return w.writes }

func (w *batching) read() metricstest.Values { return metricstest.Read(w.t, w.reg) }

// people makes users with messages. A server without the batcher does it and stops,
// so that nothing but the acks is left to do. Later servers need an epoch above 1.
func (w *batching) people(n, messages int) []person {
	w.t.Helper()
	old := w.serveWith(1, w.o, 1<<30)
	list := make([]person, n)
	for i := range list {
		p := person{user: userlog.UserID(uuid.New()), phone: userlog.DeviceID(uuid.New())}
		w.do(old, p.user, actor.RegisterDevice{Device: p.phone, Kind: commonv1.DeviceKind_DEVICE_KIND_PHONE})
		w.message(old, &p, messages)
		list[i] = p
	}
	time.Sleep(40 * time.Second) // the notifications are sent and noted as finished
	old.Close()
	w.set(func() { w.writes, w.most = 0, 0 })
	return list
}

func (w *batching) do(r *actor.Registry, u userlog.UserID, op actor.Op) {
	w.t.Helper()
	if _, err := r.Do(w.t.Context(), u, op); err != nil {
		w.t.Fatal(err)
	}
}

func (w *batching) message(r *actor.Registry, p *person, n int) {
	w.t.Helper()
	for range n {
		s := newSender()
		op := s.message(uuid.NewString())
		w.do(r, p.user, op)
		p.messages, p.senders = append(p.messages, op.MessageId), append(p.senders, s.user)
	}
}

// server makes one shard. All shards use the same batcher.
func (w *batching) server(epoch int64) *actor.Registry {
	r := actor.NewRegistry(w.config, actor.Deps{
		Log: w.store, Plain: w.store, Hints: w.store, Devices: w, Routes: w, Tasks: w.o, Users: w, Slaves: w, Metrics: w.m,
		Logger: slog.New(slog.NewJSONHandler(&w.logs, nil)), Acks: w.acks,
	}, w.mastership(epoch), actor.NewBudget(1<<30, w.m))
	w.o.set(func() { w.o.masters = append(w.o.masters, r) })
	return r
}

// wake loads users, so that only writes take time.
func (w *batching) wake(r *actor.Registry, people ...person) {
	for _, p := range people {
		w.do(r, p.user, actor.Wake{})
	}
	synctest.Wait()
}

// cursor is the number that is saved for a phone.
func (w *batching) cursor(p person) int64 {
	rows, err := w.store.LoadPlain(w.t.Context(), p.user)
	if err != nil {
		w.t.Fatal(err)
	}
	return rows.Confirmed[p.phone.String()]
}

func (w *batching) saved(what string, people []person, seq int64) {
	w.t.Helper()
	wrong := 0
	for _, p := range people {
		if w.cursor(p) != seq {
			wrong++
		}
	}
	if wrong > 0 {
		w.t.Errorf("%s: the cursors of %d of %d users are not at %d", what, wrong, len(people), seq)
	}
}

// told checks that exactly the senders of the first messages have their ticks.
func (w *batching) told(what string, people []person, seq int64) {
	w.t.Helper()
	w.o.mu.Lock()
	defer w.o.mu.Unlock()
	for _, p := range people {
		for i, sender := range p.senders {
			if got := w.o.ticks[sender] > 0; got != (int64(i) < seq) {
				w.t.Errorf("%s: message %d of a user has its tick: %v", what, i+1, got)
				return
			}
		}
	}
}

// empty checks that the batcher has nothing any more, and that each ack that it took
// has one outcome.
func (w *batching) empty() {
	w.t.Helper()
	l, v := w.acks.Load(), w.read()
	if l.Acks+l.Open+l.Due+l.Saving+l.Retrying+l.Writing != 0 || l.Bytes != 0 || l.Level != 0 {
		w.t.Errorf("left: %+v", l)
	}
	if l.PeakBytes > l.Limit {
		w.t.Errorf("%d bytes were reserved, the limit is %d", l.PeakBytes, l.Limit)
	}
	if in, out := v["chat_ack_received_total new"]+v["chat_ack_received_total merged"], v.Sum("chat_ack_settled_total"); in != out || in == 0 {
		w.t.Errorf("%v acks came in, %v have an outcome", in, out)
	}
}

// at sleeps until some time after begun, and lets everybody finish what is due.
func at(begun time.Time, after time.Duration) {
	time.Sleep(time.Until(begun.Add(after)))
	synctest.Wait()
}

func TestQ01Scenario31OneAckWaitsForTheTimer(t *testing.T) {
	t.Parallel()
	batched(t, production, func(t *testing.T, w *batching) {
		people := w.people(1, 1)
		r := w.server(2)
		defer r.Close()
		w.wake(r, people...)
		begun := time.Now()
		w.do(r, people[0].user, people[0].ack(1))
		at(begun, 199*ms)
		if w.tried() != 0 {
			t.Fatal("saved before 200 ms")
		}
		w.told("before 200 ms", people, 0)
		at(begun, 200*ms)
		if w.tried() != 1 {
			t.Fatalf("%d writes after 200 ms", w.tried())
		}
		w.saved("after 200 ms", people, 1)
		at(begun, 300*ms)
		w.told("later", people, 1)
		w.empty()
		if v := w.read(); v["chat_ack_batches_total time"] != 1 || v.Sum("chat_ack_batches_total") != 1 || v["chat_ack_received_total new"] != 1 || v["chat_ack_numbers_saved_total"] != 1 {
			t.Errorf("metrics %v", v)
		}
	})
}

// 512 users in three shards of one server: the 512th ack makes all of them due. They
// have nothing in common, so that costs 512 writes.
func TestQ02Q05Scenario32AFullBatch(t *testing.T) {
	t.Parallel()
	batched(t, production, func(t *testing.T, w *batching) {
		people := w.people(512, 1)
		shards := []*actor.Registry{w.server(2), w.server(2), w.server(2)}
		for i, p := range people {
			w.wake(shards[i%3], p)
		}
		w.set(func() {
			w.plain = func(do func() error) error { time.Sleep(ms); return do() }
		})
		begun := time.Now()
		for i, p := range people[:511] {
			w.do(shards[i%3], p.user, p.ack(1))
		}
		at(begun, 100*ms)
		if l := w.acks.Load(); l.Acks != 511 || l.Open != 511 || w.tried() != 0 {
			t.Fatalf("after 511 acks: %d writes, %+v", w.tried(), l)
		}
		w.do(shards[511%3], people[511].user, people[511].ack(1))
		at(begun, 110*ms) // 8 times 64 writes
		if w.tried() != 512 || w.most != 64 {
			t.Errorf("%d writes, at most %d at the same time; want 512 and 64", w.tried(), w.most)
		}
		w.saved("after 512 acks", people, 1)
		at(begun, 180*ms)
		w.told("after 512 acks", people, 1)
		w.empty()
		if v := w.read(); v["chat_ack_batches_total count"] != 1 || v.Sum("chat_ack_batches_total") != 1 || v["chat_ack_batch_users sum"] != 512 || v["chat_ack_numbers_saved_total"] != 512 {
			t.Errorf("metrics %v", v)
		}
		for _, r := range shards {
			r.Close()
		}
	})
}

// Acks that come while the user's write is on its way: they need no second place at
// the same time, and they are saved with their own batch.
func TestScenario33AcksDuringAWrite(t *testing.T) {
	t.Parallel()
	for _, takes := range []time.Duration{50 * ms, 500 * ms} { // over before the second batch is due, and after it
		t.Run(takes.String(), func(t *testing.T) {
			batched(t, production, func(t *testing.T, w *batching) {
				people := w.people(1, 3)
				p := people[0]
				r := w.server(2)
				defer r.Close()
				w.wake(r, p)
				w.set(func() { w.plain = func(do func() error) error { time.Sleep(takes); return do() } })
				begun := time.Now()
				w.do(r, p.user, p.ack(1))
				at(begun, 210*ms) // it is being written
				w.do(r, p.user, p.ack(2))
				w.do(r, p.user, p.ack(3))
				at(begun, 200*ms+takes)
				w.saved("the first write", people, 1)
				second := max(410*ms, 200*ms+takes)
				if takes < 200*ms {
					at(begun, second-ms)
					if w.tried() != 1 {
						t.Error("the second write did not wait for its batch")
					}
				}
				at(begun, second)
				if w.tried() != 2 || w.most != 1 {
					t.Errorf("%d writes, %d at the same time", w.tried(), w.most)
				}
				at(begun, second+takes)
				w.saved("the second write", people, 3)
				time.Sleep(time.Second)
				w.told("in the end", people, 3)
				if v := w.read(); v["chat_ack_received_total new"] != 2 || v["chat_ack_received_total merged"] != 1 || v["chat_ack_numbers_saved_total"] != 2 {
					t.Errorf("metrics %v", v)
				}
				w.empty()
			})
		})
	}
}

// Cassandra stands still, and the memory fills up: at 70% nobody waits for the timer
// any more, at 90% new messages are refused, and at 100% acks are. Afterwards the
// refused devices name their numbers again, and nothing is missing.
func TestQ03Scenarios34To36TheMemoryFillsUp(t *testing.T) {
	t.Parallel()
	c := production
	c.Bytes, c.Writes = ackbatch.MinBytes, 4
	const user = 8 << 10 // that one user with an ack needs
	batched(t, c, func(t *testing.T, w *batching) {
		people := w.people(200, 1)
		r := w.server(2)
		defer r.Close()
		w.wake(r, people...)
		again := make(chan struct{})
		w.set(func() { w.plain = func(do func() error) error { <-again; return do() } })
		begun := time.Now()
		share := func(percent int) int { return (percent*int(c.Bytes)/100 + user - 1) / user } // users that reach it

		next := 0
		fill := func(upTo int) {
			for ; next < upTo; next++ {
				w.do(r, people[next].user, people[next].ack(1))
			}
			synctest.Wait()
		}
		fill(share(70) - 1)
		if l := w.acks.Load(); l.Level != 0 || w.tried() != 0 {
			t.Errorf("below 70%%: %d writes, %+v", w.tried(), l)
		}
		fill(share(70))
		if l := w.acks.Load(); l.Level != 1 || w.tried() != 4 || l.Due != next-4 || time.Since(begun) != 0 {
			t.Errorf("at 70%%: %d writes, %+v", w.tried(), l)
		}
		message := func() error {
			_, err := r.Do(t.Context(), people[199].user, newSender().message(uuid.NewString()))
			return err
		}
		if err := message(); err != nil {
			t.Errorf("at 70%% a message is refused: %v", err)
		}
		fill(share(90))
		if err := message(); !errors.Is(err, actor.ErrBusy) || w.acks.Load().Level != 2 {
			t.Errorf("at 90%% a message gets %v, %+v", err, w.acks.Load())
		}
		fill(len(people)) // over the limit
		l, v := w.acks.Load(), w.read()
		fit := int(c.Bytes) / user
		if l.Bytes > l.Limit || l.Open+l.Due+l.Saving != fit || v["chat_ack_received_total busy"] != float64(len(people)-fit) || v["chat_ack_sends_refused_total"] != 1 {
			t.Errorf("full: %+v, refused %v; want %d users", l, v["chat_ack_received_total busy"], fit)
		}
		w.told("while nothing is saved", people, 0)

		close(again)
		time.Sleep(time.Second)
		w.saved("those who were accepted", people[:fit], 1)
		w.saved("those who were refused", people[fit:], 0)
		w.empty()
		if err := message(); err != nil {
			t.Errorf("afterwards a message is refused: %v", err)
		}
		for _, p := range people { // devices repeat what they have
			w.do(r, p.user, p.ack(1))
		}
		time.Sleep(time.Second)
		w.saved("in the end", people, 1)
		w.told("in the end", people, 1)
		w.empty()
	})
}

func TestQ04OneNumberForManyAcks(t *testing.T) {
	t.Parallel()
	batched(t, production, func(t *testing.T, w *batching) {
		people := w.people(1, 110)
		p := people[0]
		r := w.server(2)
		defer r.Close()
		w.wake(r, p)
		for _, seq := range []int64{101, 102, 108, 110, 110, 50, 5000} { // 5000: more than there is
			w.do(r, p.user, p.ack(seq))
		}
		time.Sleep(time.Second)
		w.saved("in the end", people, 110)
		w.told("in the end", people, 110)
		v := w.read()
		if v["chat_ack_received_total new"] != 1 || v["chat_ack_received_total merged"] != 3 || v["chat_ack_received_total duplicate"] != 3 {
			t.Errorf("metrics %v", v)
		}
		if v["chat_ack_numbers_saved_total"] != 1 || v["chat_ack_batch_acks sum"] != 4 {
			t.Errorf("%v numbers for %v acks, want 1 for 4", v["chat_ack_numbers_saved_total"], v["chat_ack_batch_acks sum"])
		}
		w.empty()
	})
}

// Users confirm from everywhere at the same time, while plain writes fail or take
// long and servers stop and start. In the end every phone has its number, every
// sender the tick, and every ack one outcome.
func TestQ06ProducersTimersAndStops(t *testing.T) {
	t.Parallel()
	for seed := range uint64(10) {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			t.Parallel()
			c := ackbatch.Config{Acks: 20, Delay: 200 * time.Millisecond, Bytes: ackbatch.MinBytes, Writes: 3}
			batched(t, c, func(t *testing.T, w *batching) {
				const messages = 20
				people := w.people(60, messages)
				var mu sync.Mutex
				rnd := rand.New(rand.NewPCG(seed, 6))
				chance := func(n int) bool { mu.Lock(); defer mu.Unlock(); return rnd.IntN(n) == 0 }
				within := func(d time.Duration) time.Duration {
					mu.Lock()
					defer mu.Unlock()
					return time.Duration(rnd.Int64N(int64(d)))
				}
				w.set(func() {
					w.plain = func(do func() error) error {
						time.Sleep(within(30 * ms))
						switch {
						case chance(8):
							return actor.ErrUnknown
						case chance(8):
							_ = do()
							return actor.ErrUnknown
						}
						return do()
					}
				})
				var lock sync.RWMutex
				epoch := int64(2)
				r := w.server(epoch)
				var phones sync.WaitGroup
				for _, p := range people {
					phones.Go(func() {
						for seq := int64(1); seq <= messages; {
							time.Sleep(within(300 * ms))
							lock.RLock()
							_, err := r.Do(t.Context(), p.user, p.ack(seq))
							lock.RUnlock()
							if err == nil {
								seq += 1 + int64(within(3))
							}
						}
					})
				}
				for range 4 {
					time.Sleep(500 * ms)
					lock.RLock()
					r.Close() // while others call it
					lock.RUnlock()
					lock.Lock()
					epoch++
					r = w.server(epoch)
					lock.Unlock()
				}
				phones.Wait()
				w.set(func() { w.plain = nil })
				for range 2 { // devices name their number when they connect
					for _, p := range people {
						w.do(r, p.user, p.ack(messages))
					}
					time.Sleep(10 * time.Second)
				}
				w.saved("in the end", people, messages)
				time.Sleep(time.Minute)
				w.told("in the end", people, messages)
				r.Close()
				w.empty()
			})
		})
	}
}

// Cassandra fails for 20 seconds. The tries are limited, also all together, a user
// has one place at most, and afterwards nobody waits for long.
func TestQ07CassandraIsAway(t *testing.T) {
	t.Parallel()
	c := production
	c.Writes = 8
	batched(t, c, func(t *testing.T, w *batching) {
		people := w.people(300, 1)
		r := w.server(2)
		defer r.Close()
		w.wake(r, people...)
		w.set(func() {
			w.plain = func(func() error) error { time.Sleep(20 * ms); return actor.ErrUnknown }
		})
		begun := time.Now()
		for _, p := range people[:299] {
			w.do(r, p.user, p.ack(1))
		}
		at(begun, 20*time.Second)
		// 0.2 + 0.2 + 0.4 + 0.8 + 1.6 + 3.2 + 5 + 5: no more than about 9 tries, or 14 with jitter
		if n := w.tried(); w.most > 8 || n > 299*14 || n < 299*4 {
			t.Errorf("%d tries for 299 users, %d at the same time", n, w.most)
		}
		if l := w.acks.Load(); l.Retrying+l.Due+l.Saving != 299 {
			t.Errorf("%+v", l)
		}
		w.told("while nothing is saved", people, 0)
		w.set(func() { w.plain = func(do func() error) error { time.Sleep(5 * ms); return do() } })
		w.do(r, people[299].user, people[299].ack(1))
		at(begun, 20*time.Second+400*ms)
		w.saved("the new one", people[299:], 1)
		at(begun, 27*time.Second)
		w.saved("later", people, 1)
		w.told("later", people, 1)
		w.empty()
	})
}

// One user confirms something every millisecond. The others still get their turn 200
// ms after the first ack of their batch at the latest.
func TestQ08AQuietUserDoesNotWaitLonger(t *testing.T) {
	t.Parallel()
	c := production
	c.Writes = 1
	batched(t, c, func(t *testing.T, w *batching) {
		people := w.people(6, 1)
		quiet, hot := people[:5], person{user: userlog.UserID(uuid.New()), phone: userlog.DeviceID(uuid.New())}
		before := w.server(1) // it gave the phone the messages
		w.do(before, hot.user, actor.RegisterDevice{Device: hot.phone, Kind: commonv1.DeviceKind_DEVICE_KIND_PHONE})
		w.message(before, &hot, 1000)
		before.Close()
		r := w.server(2)
		defer r.Close()
		w.wake(r, hot)
		w.wake(r, quiet...)
		time.Sleep(time.Minute)
		w.set(func() {
			w.writes = 0
			w.plain = func(do func() error) error { time.Sleep(3 * ms); return do() }
		})
		begun := time.Now()
		var phone sync.WaitGroup
		phone.Go(func() {
			for i := range 1000 {
				at := begun.Add(time.Duration(i) * ms)
				time.Sleep(time.Until(at))
				w.do(r, hot.user, hot.ack(int64(i+1)))
			}
		})
		for i, after := range []time.Duration{0, 50 * ms, 110 * ms, 150 * ms, 199 * ms} {
			time.Sleep(time.Until(begun.Add(after)))
			w.do(r, quiet[i].user, quiet[i].ack(1))
		}
		at(begun, 199*ms)
		w.saved("before the time", quiet, 0)
		at(begun, 200*ms+6*3*ms) // one after the other
		w.saved("after the time", quiet, 1)
		phone.Wait()
		time.Sleep(time.Second)
		w.saved("the busy one", []person{hot}, 1000)
		w.told("the busy one", []person{hot}, 1000)
		if v := w.read(); v["chat_ack_numbers_saved_total"] > 5+7 || w.most != 1 {
			t.Errorf("%v numbers for 1,005 acks, %d writes at the same time", v["chat_ack_numbers_saved_total"], w.most)
		}
		w.empty()
	})
}

// A plain write for something else takes the acks along. Nothing is left to do when
// their time comes.
func TestAnotherWriteTakesTheAcksAlong(t *testing.T) {
	t.Parallel()
	batched(t, production, func(t *testing.T, w *batching) {
		people := w.people(2, 1)
		r := w.server(2)
		defer r.Close()
		w.wake(r, people...)
		begun := time.Now()
		w.do(r, people[0].user, people[0].ack(1))
		at(begun, 50*ms)
		w.do(r, people[1].user, people[1].ack(1))
		w.do(r, people[0].user, tick(uuid.NewString()))
		synctest.Wait()
		w.saved("with the ticks", people[:1], 1)
		if l := w.acks.Load(); l.Acks != 1 || l.Open != 1 {
			t.Errorf("%+v, want the ack of the other user", l)
		}
		writes := w.tried()
		at(begun, 249*ms) // the first ack would have been due after 200 ms
		if w.tried() != writes {
			t.Error("a write for nothing")
		}
		at(begun, 250*ms)
		w.saved("the other user", people, 1)
		w.empty()
		if v := w.read(); v["chat_ack_settled_total other_write"] != 1 || v["chat_ack_settled_total batch"] != 1 {
			t.Errorf("metrics %v", v)
		}
	})
}

// An ack for ticks alone needs no write of its own. It goes with the next one.
func TestAnAckForTicksTakesNoPlace(t *testing.T) {
	t.Parallel()
	batched(t, production, func(t *testing.T, w *batching) {
		people := w.people(1, 1)
		p := people[0]
		r := w.server(2)
		defer r.Close()
		w.set(func() { w.alive["c1"] = true })
		w.do(r, p.user, actor.Attach{Device: p.phone, Route: actor.Route{Server: "s", Conn: "c1"}})
		w.do(r, p.user, p.ack(1))
		time.Sleep(time.Minute)
		w.do(r, p.user, tick(uuid.NewString()))
		time.Sleep(5 * time.Minute) // until nothing more is saved for the ticks
		writes := w.tried()
		w.do(r, p.user, p.ack(5000))
		time.Sleep(time.Second)
		if l, v := w.acks.Load(), w.read(); w.tried() != writes || l.Bytes != 0 || l.Open != 0 || v["chat_ack_received_total ticks_only"] != 1 {
			t.Errorf("%d writes more, %+v", w.tried()-writes, l)
		}
		time.Sleep(10 * time.Minute)
		// The ack, 30 seconds later that its tick is told, and then the deletes.
		if saved := w.read()["chat_ack_numbers_saved_total"]; w.tried() != writes+3 || saved != 2 || w.cursor(p) <= 1 {
			t.Errorf("%d writes more, %v numbers saved, cursor %d", w.tried()-writes, saved, w.cursor(p))
		}
		w.empty()
	})
}

// The device whose ack waits is removed.
func TestTheDeviceIsGone(t *testing.T) {
	t.Parallel()
	batched(t, production, func(t *testing.T, w *batching) {
		p := w.people(1, 1)[0]
		r := w.server(2)
		defer r.Close()
		w.do(r, p.user, p.ack(1))
		w.do(r, p.user, actor.UserEvent{Event: &userv1.UserEvent{Meta: &commonv1.EventMeta{EventId: uuid.NewString(), OccurredAtMs: time.Now().UnixMilli()},
			UserId: p.user.String(), Change: &userv1.UserEvent_DeviceRemoved{DeviceRemoved: &userv1.DeviceRemoved{DeviceId: p.phone.String()}}}})
		w.do(r, p.user, p.ack(1))
		time.Sleep(time.Second)
		if v := w.read(); v["chat_ack_settled_total dropped"] != 1 || v["chat_ack_received_total unknown_device"] != 1 {
			t.Errorf("metrics %v", v)
		}
		w.empty()
	})
}

// A server that stops saves the acks that wait. What it cannot save is counted, and
// the device names its number again at the next one.
func TestAStopWithWaitingAcks(t *testing.T) {
	t.Parallel()
	for _, works := range []bool{true, false} {
		t.Run(fmt.Sprint("the last write works: ", works), func(t *testing.T) {
			batched(t, production, func(t *testing.T, w *batching) {
				people := w.people(20, 1)
				r := w.server(2)
				for _, p := range people {
					w.do(r, p.user, p.ack(1))
				}
				if !works {
					w.set(func() { w.plain = func(func() error) error { return actor.ErrUnknown } })
				}
				r.Close()
				w.empty()
				w.set(func() { w.plain = nil })
				how, seq := "chat_ack_settled_total other_write", int64(1)
				if !works {
					how, seq = "chat_ack_settled_total left", 0
				}
				if v := w.read(); v[how] != 20 {
					t.Errorf("metrics %v", v)
				}
				w.saved("after the stop", people, seq)
				next := w.server(3)
				defer next.Close()
				for _, p := range people {
					w.do(next, p.user, p.ack(1))
				}
				time.Sleep(time.Second)
				w.saved("at the next server", people, 1)
				w.told("at the next server", people, 1)
			})
		})
	}
}

// The master is replaced while acks wait: the state is loaded again or the actor
// ends, and no place and no memory stays behind.
func TestReplacedWhileAcksWait(t *testing.T) {
	t.Parallel()
	batched(t, production, func(t *testing.T, w *batching) {
		people := w.people(20, 1)
		old := w.server(2)
		for _, p := range people {
			w.do(old, p.user, p.ack(1))
		}
		next := w.server(3)
		for _, p := range people {
			w.wake(next, p)
			_, _ = old.Do(t.Context(), p.user, tick(uuid.NewString())) // asks ZooKeeper, which says no
		}
		time.Sleep(time.Minute)
		old.Close()
		for _, p := range people {
			w.do(next, p.user, p.ack(1))
		}
		time.Sleep(time.Second)
		w.saved("in the end", people, 1)
		time.Sleep(time.Minute)
		w.told("in the end", people, 1)
		next.Close()
		w.empty()
	})
}

// The load is not sure of the newest entry, so a batch must come before any plain
// write. The acks wait for it and are saved right after it.
func TestAcksAfterAnUnsureLoad(t *testing.T) {
	t.Parallel()
	batched(t, production, func(t *testing.T, w *batching) {
		p := w.people(1, 1)[0]
		old := w.server(2)
		w.message(old, &p, 1)                     // a batch
		w.do(old, p.user, tick(uuid.NewString())) // the newest entry, in a plain write
		w.set(func() { w.plain = func(func() error) error { return errors.New("away") } })
		old.Close() // cannot save that the message has its id row
		w.set(func() { w.plain = nil })

		r := w.server(3)
		defer r.Close()
		batches, begun := w.read()["chat_batch_result_total saved"], time.Now()
		w.do(r, p.user, p.ack(5000))
		at(begun, 200*ms)
		if got := w.read()["chat_batch_result_total saved"] - batches; got != 1 {
			t.Errorf("%v batches came first, want 1", got)
		}
		if got := w.cursor(p); got <= 1 {
			t.Errorf("the cursor is at %d", got)
		}
		w.empty()
	})
}
