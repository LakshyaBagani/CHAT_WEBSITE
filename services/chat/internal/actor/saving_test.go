package actor_test

import (
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/actor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
)

// began is an operation whose answer comes later.
type began struct {
	over chan struct{}
	err  error
	took time.Duration
}

func (w *world) begin(op actor.Op) *began {
	b, start := &began{over: make(chan struct{})}, time.Now()
	wait, err := w.actors.Start(w.t.Context(), w.owner, op)
	if err != nil {
		w.t.Fatal(err)
	}
	go func() {
		_, b.err = wait()
		b.took = time.Since(start)
		close(b.over)
	}()
	return b
}

// want checks the answer and when it came.
func (b *began) want(t *testing.T, what string, err error, took time.Duration) {
	t.Helper()
	<-b.over
	if !errors.Is(b.err, err) || b.took != took {
		t.Errorf("%s: answered with %v after %v, want %v after %v", what, b.err, b.took, err, took)
	}
}

// ascending checks that no connection got a lower number after a higher one.
func (w *world) ascending() {
	w.t.Helper()
	w.mu.Lock()
	defer w.mu.Unlock()
	for conn, list := range w.got {
		for i := 1; i < len(list); i++ {
			if list[i].Seq <= list[i-1].Seq {
				w.t.Errorf("%s got %d after %d", conn, list[i].Seq, list[i-1].Seq)
			}
		}
	}
}

// nothingLeft lets the phone confirm everything and the actor stop.
func (w *world) nothingLeft(conn string) {
	w.t.Helper()
	w.ascending()
	w.oneMeaning()
	w.ackAll(conn)
	time.Sleep(6 * time.Minute)
	if w.actors.Has(w.owner) {
		w.t.Error("the actor still runs")
	}
	if messages, ticks, tasks := len(w.store.Entries(w.owner)), len(w.store.Ticking(w.owner)), w.tasksLeft(); messages+ticks+tasks > 0 {
		w.t.Errorf("left: %d messages, %d ticks, %d tasks", messages, ticks, tasks)
	}
}

const batchTakes = 6 * ms

// However long ticks take that are being saved, a message waits only for its own
// batch. This takes the ticks along, so both are answered and delivered with it.
func TestNoMessageWaitsForTicks(t *testing.T) {
	for _, tt := range []struct{ plain, confirm, after time.Duration }{
		{2 * ms, 1500 * time.Microsecond, ms},
		{2 * ms, 1500 * time.Microsecond, 3 * ms}, // ZooKeeper is being asked
		{50 * ms, 50 * ms, ms},
		{50 * ms, 50 * ms, 70 * ms},
		{time.Second, time.Second, ms},
		{time.Second, time.Second, 1500 * ms},
	} {
		t.Run(fmt.Sprintf("%v and %v, after %v", tt.plain, tt.confirm, tt.after), func(t *testing.T) {
			runPlain(t, func(t *testing.T, w *world, c *calls) {
				c.takes("write", batchTakes)
				c.takes("write_plain", tt.plain)
				c.takes("confirm", tt.confirm)
				id, message := uuid.NewString(), newSender().message(uuid.NewString())
				ticks := w.begin(tick(id))
				time.Sleep(tt.after)
				w.begin(message).want(t, "the message", nil, batchTakes)
				ticks.want(t, "the ticks", nil, tt.after+batchTakes)
				synctest.Wait()
				w.wantOnce("c1", id)
				w.wantOnce("c1", message.MessageId)
				if n := c.count("write"); n != 1 {
					t.Errorf("%d batches", n)
				}
				time.Sleep(3 * time.Second)
				w.nothingLeft("c1")
			})
		})
	}
}

// The same for the note that tasks are finished.
func TestNoMessageWaitsForFinishedTasks(t *testing.T) {
	runPlain(t, func(t *testing.T, w *world, c *calls) {
		c.takes("write", batchTakes)
		c.takes("write_plain", time.Second)
		s := newSender()
		w.send(s) // Kafka has its copy at once; 200 ms later the note begins
		time.Sleep(300 * ms)
		if n := c.count("write_plain"); n != 1 {
			t.Fatalf("%d plain writes", n)
		}
		w.begin(s.message(uuid.NewString())).want(t, "the message", nil, batchTakes)
		time.Sleep(3 * time.Second)
		w.nothingLeft("c1")
	})
}

// More ticks come while some are being saved. They do not wait either.
func TestTicksDuringTheWriteOfOthers(t *testing.T) {
	runPlain(t, func(t *testing.T, w *world, c *calls) {
		c.takes("write", batchTakes)
		c.takes("write_plain", time.Second)
		one, two := uuid.NewString(), uuid.NewString()
		first := w.begin(tick(one))
		time.Sleep(10 * ms)
		w.begin(tick(two)).want(t, "the later ticks", nil, batchTakes)
		first.want(t, "the first ticks", nil, 10*ms+batchTakes)
		synctest.Wait()
		w.wantOnce("c1", one)
		w.wantOnce("c1", two)
		time.Sleep(3 * time.Second)
		w.ackAll("c1")
		w.send(newSender()) // the rows of ticks that needed a batch go with a later one
		synctest.Wait()
		w.nothingLeft("c1")
	})
}

// Finished tasks have to wait for the plain write that is on its way: there is
// never a second one, and each caller gets its answer.
func TestOnePlainWriteAtATime(t *testing.T) {
	runPlain(t, func(t *testing.T, w *world, c *calls) {
		running := 0
		slowly := func(do func() error) error {
			if running++; running > 1 {
				t.Error("two plain writes at the same time")
			}
			time.Sleep(500 * ms)
			running--
			return do()
		}
		w.send(newSender()) // the note about its tasks is due in 200 ms
		c.next("write_plain", slowly)
		id := uuid.NewString()
		ticks := w.begin(tick(id))
		time.Sleep(10 * ms)
		w.set(func() { w.kafka = nil })
		c.next("write_plain", slowly)
		w.must(actor.MarkRead{Read: userlog.Read{Device: w.phone.String(), Chat: userlog.Direct(uuid.NewString()),
			UpTo: []*chatv1.ReadUpTo{{SenderId: uuid.NewString(), UpTo: &commonv1.Position{SavedAtMs: 1, MessageId: uuid.NewString()}}}}})
		synctest.Wait()
		if w.sent("Receipts") != 1 {
			t.Fatal("the test needs a finished task")
		}
		<-ticks.over
		if ticks.err != nil {
			t.Error(ticks.err)
		}
		time.Sleep(2 * time.Second)
		if n := c.count("write_plain"); n != 2 {
			t.Errorf("%d plain writes, want one for the ticks and one for the task", n)
		}
		synctest.Wait()
		w.wantOnce("c1", id)
		w.nothingLeft("c1")
	})
}

// An ack that is repeated plans a batch, and then there is nothing for it. This
// must not touch the ticks that are on their way.
func TestNothingToFlushWhileTicksAreSaved(t *testing.T) {
	runPlainMode(t, "receipts", func(t *testing.T, w *world, c *calls) {
		c.takes("write_plain", time.Second)
		id := uuid.NewString()
		ticks := w.begin(tick(id))
		time.Sleep(10 * ms)
		w.must(actor.Ack{Device: w.phone, Seq: 1})
		ticks.want(t, "ticks", nil, time.Second)
		synctest.Wait()
		w.wantOnce("c1", id)
		if c.count("write") != 0 || c.count("write_plain") != 1 {
			t.Errorf("%v", c.n)
		}
	})
}

// The actor does not stop while ticks are on their way: another one would load the
// log without them.
func TestNoStopWhileTicksAreSaved(t *testing.T) {
	runPlain(t, func(t *testing.T, w *world, c *calls) {
		w.actors.Close()
		w.config.Idle = 100 * ms
		w.actors = w.master(1)
		w.send(newSender()) // sets numbers aside
		synctest.Wait()
		w.ackAll("c1")
		time.Sleep(time.Minute)
		c.takes("write_plain", time.Second)
		id := uuid.NewString()
		ticks := w.begin(tick(id))
		time.Sleep(500 * ms)
		w.connect("c2")
		w.attach("c2")
		ticks.want(t, "ticks", nil, time.Second)
		synctest.Wait()
		w.wantOnce("c2", id)
		w.nothingLeft("c2")
	})
}

// A phone connects while ticks are on their way. It has everything else, but must
// not count as having them.
func TestPhoneConnectsWhileTicksAreSaved(t *testing.T) {
	runPlain(t, func(t *testing.T, w *world, c *calls) {
		c.takes("write_plain", 100*ms)
		id := uuid.NewString()
		ticks := w.begin(tick(id))
		time.Sleep(10 * ms)
		w.connect("c2")
		w.begin(actor.Attach{Device: w.phone, Route: actor.Route{Server: "s", Conn: "c2"}}).want(t, "attach", nil, 0)
		w.must(actor.Ack{Device: w.phone, Seq: 1 << 40}) // and it names a number that nobody gave out
		synctest.Wait()
		if got := w.received("c2"); len(got) != 0 {
			t.Errorf("got %v before it was saved", got)
		}
		ticks.want(t, "the ticks", nil, 100*ms)
		synctest.Wait()
		w.wantOnce("c2", id)
		w.nothingLeft("c2")
	})
}

// The same if it first names a number that nobody gave out, and then connects.
func TestPhoneNamesANumberWhileTicksAreSaved(t *testing.T) {
	for _, mode := range []string{"receipts", "all"} {
		t.Run(mode, func(t *testing.T) {
			runPlainMode(t, mode, func(t *testing.T, w *world, c *calls) {
				c.takes("write_plain", 100*ms)
				id := uuid.NewString()
				ticks := w.begin(tick(id))
				time.Sleep(10 * ms)
				w.must(actor.Ack{Device: w.phone, Seq: 1 << 40})
				w.connect("c2")
				w.attach("c2")
				ticks.want(t, "the ticks", nil, 100*ms)
				synctest.Wait()
				w.wantOnce("c2", id)
				w.nothingLeft("c2")
			})
		})
	}
}

// Whatever becomes of the plain write, the ticks are answered truly and arrive
// once: with a batch in between, and without. Only if ZooKeeper does not confirm
// them, they come twice, because the log is loaded again and has them.
func TestResultsOfTicksOnTheirWay(t *testing.T) {
	const takes = 50 * ms
	for _, during := range []bool{false, true} {
		for _, was := range []string{"saved", "lost", "saved, but not answered", "late", notConfirmed} {
			t.Run(fmt.Sprintf("%s, message %v", was, during), func(t *testing.T) {
				runPlain(t, func(t *testing.T, w *world, c *calls) {
					var late func() error
					want, times := error(actor.ErrUnavailable), 1
					switch was {
					case "saved":
						want = nil
						c.next("write_plain", func(do func() error) error { time.Sleep(takes); return do() })
					case "lost":
						c.next("write_plain", func(func() error) error { time.Sleep(takes); return actor.ErrUnknown })
					case "saved, but not answered":
						c.next("write_plain", func(do func() error) error { _ = do(); time.Sleep(takes); return actor.ErrUnknown })
					case "late":
						c.next("write_plain", func(do func() error) error { late = do; time.Sleep(takes); return actor.ErrUnknown })
					default:
						c.next("confirm", func(func() error) error { time.Sleep(takes); return actor.ErrUnknown })
						if !during {
							times = 2
						}
					}
					id := uuid.NewString()
					ticks := w.begin(tick(id))
					time.Sleep(10 * ms)
					if during {
						message := w.send(newSender())
						ticks.want(t, "ticks that went with a batch", nil, 10*ms)
						synctest.Wait()
						w.wantOnce("c1", message)
					} else {
						ticks.want(t, "ticks", want, takes)
						if want != nil {
							w.must(tick(id)) // the consumer repeats them
						}
					}
					time.Sleep(time.Second)
					synctest.Wait()
					w.wantTimes("c1", id, times)
					if late != nil {
						_ = late()
					}
					if was == notConfirmed {
						w.tickRowsGo()
					}
					w.nothingLeft("c1")
				})
			})
		}
	}
}

// A batch has an unknown result while ticks are on their way. The log must not be
// loaded before these have a result: they would be saved, but nobody would get them.
func TestUnknownBatchWhileTicksAreSaved(t *testing.T) {
	for _, landed := range []bool{false, true} {
		for _, saved := range []bool{false, true} {
			t.Run(fmt.Sprintf("batch landed %v, ticks saved %v", landed, saved), func(t *testing.T) {
				runPlain(t, func(t *testing.T, w *world, c *calls) {
					var over time.Time // of the plain write
					c.next("write_plain", func(do func() error) error {
						time.Sleep(300 * ms)
						over = time.Now()
						if !saved {
							return actor.ErrUnknown
						}
						return do()
					})
					c.next("write", func(do func() error) error {
						if landed {
							_ = do()
						}
						return actor.ErrUnknown
					})
					c.next("load_plain", func(do func() error) error {
						if over.IsZero() {
							t.Error("the log is loaded while ticks are on their way")
						}
						return do()
					})
					id, message := uuid.NewString(), newSender().message(uuid.NewString())
					ticks := w.begin(tick(id))
					time.Sleep(10 * ms)
					w.begin(message).want(t, "a batch with an unknown result", actor.ErrUnavailable, 0)
					w.must(message) // the app repeats it
					if saved {
						ticks.want(t, "ticks", nil, 300*ms)
					} else {
						ticks.want(t, "ticks", actor.ErrUnavailable, 300*ms)
						w.must(tick(id))
					}
					time.Sleep(time.Second)
					synctest.Wait()
					w.wantOnce("c1", message.MessageId)
					if got := w.received("c1"); !slices.Contains(got, id) {
						t.Error("the ticks are lost")
					}
					w.nothingLeft("c1")
				})
			})
		}
	}
}

// A new master takes over while the old one saves ticks, and the old one gets a
// message then. It must confirm neither.
func TestNewMasterWhileTicksAreSaved(t *testing.T) {
	runPlain(t, func(t *testing.T, w *world, c *calls) {
		var second *actor.Registry
		c.next("write_plain", func(do func() error) error {
			time.Sleep(50 * ms)
			second = w.master(2)
			if _, err := second.Do(t.Context(), w.owner, actor.Wake{}); err != nil {
				t.Error(err)
			}
			time.Sleep(50 * ms)
			return do()
		})
		c.takes("write", 5*ms)
		id, message := uuid.NewString(), newSender().message(uuid.NewString())
		ticks := w.begin(tick(id))
		time.Sleep(60 * ms)
		refused := w.begin(message)
		<-refused.over
		<-ticks.over
		if !errors.Is(refused.err, actor.ErrUnavailable) || !errors.Is(ticks.err, actor.ErrUnavailable) {
			t.Errorf("the old master answers %v and %v", refused.err, ticks.err)
		}
		synctest.Wait()
		if w.actors.Has(w.owner) {
			t.Error("the old actor goes on")
		}
		w.actors.Close()
		w.actors = second
		w.must(tick(id))
		w.must(message)
		w.connect("c2")
		w.attach("c2")
		synctest.Wait()
		w.wantOnce("c2", id)
		w.wantOnce("c2", message.MessageId)
		w.must(tick(uuid.NewString())) // when it is confirmed, the row that the old master wrote goes, too
		synctest.Wait()
		w.nothingLeft("c2")
	})
}

// An ack goes with the finished tasks that wait to be saved, so the sender hears
// that the message was delivered as early as without plain writes, and with as
// many batches.
func TestAckGoesWithFinishedTasks(t *testing.T) {
	for _, tt := range []struct{ ack, batch time.Duration }{ // after Kafka has the copy
		{0, 200 * ms},
		{30 * ms, 200 * ms},
		{190 * ms, 200 * ms},
		{300 * ms, 500 * ms}, // the tasks were saved before it
	} {
		t.Run(fmt.Sprintf("after %v", tt.ack), func(t *testing.T) {
			runPlain(t, func(t *testing.T, w *world, c *calls) {
				before := w.sent("Receipts")
				w.send(newSender())
				start, took := time.Now(), time.Duration(0)
				c.next("write", func(do func() error) error { took = time.Since(start); return do() })
				time.Sleep(tt.ack)
				synctest.Wait()
				w.ackAll("c1")
				time.Sleep(tt.batch - tt.ack)
				synctest.Wait()
				if n := w.sent("Receipts") - before; took != tt.batch || n != 1 {
					t.Errorf("%d ticks for the sender, with a batch after %v, want 1 after %v", n, took, tt.batch)
				}
				time.Sleep(2 * time.Second)
				if n := c.count("write"); n != 2 {
					t.Errorf("%d batches, want one for the message and one for the ack", n)
				}
				w.nothingLeft("c1")
			})
		})
	}
}

// A server stops while ticks are on their way. The callers get the true answer.
func TestStopWhileTicksAreSaved(t *testing.T) {
	for _, saved := range []bool{true, false} {
		t.Run(fmt.Sprintf("saved %v", saved), func(t *testing.T) {
			runPlain(t, func(t *testing.T, w *world, c *calls) {
				c.takes("write_plain", 300*ms)
				c.failing("confirm", !saved)
				id := uuid.NewString()
				ticks := w.begin(tick(id))
				time.Sleep(10 * ms)
				var closing sync.WaitGroup
				closing.Go(w.actors.Close)
				if saved {
					ticks.want(t, "ticks", nil, 300*ms)
				} else {
					ticks.want(t, "ticks", actor.ErrUnavailable, 300*ms)
				}
				closing.Wait()
				c.failing("confirm", false)
				w.actors = w.master(2)
				w.connect("c2")
				w.attach("c2")
				synctest.Wait()
				w.wantOnce("c2", id) // it was written in both cases
				w.nothingLeft("c2")
			})
		})
	}
}
