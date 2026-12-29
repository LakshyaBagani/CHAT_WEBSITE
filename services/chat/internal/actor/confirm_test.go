package actor_test

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	userv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/user/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/actor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
)

// fix starts the server again with these repairs.
func (w *world) fix(f userlog.Fixes) {
	w.actors.Close()
	w.config.Limits.Fixes = f
	w.actors = w.master(1)
}

func (w *world) ownMessage(id string) actor.Append {
	return actor.Append{Entry: &chatv1.LogEntry{EntryId: id, Body: &chatv1.LogEntry_Message{Message: &chatv1.Message{
		MessageId: id, SenderId: w.owner.String(), SenderDeviceId: w.phone.String(), Chat: userlog.Direct(uuid.NewString()), SavedAtMs: time.Now().UnixMilli()}}}}
}

// A new master has taken over and has linked a website. The old one has not
// noticed it, and decides from what it knows that a request changes nothing.
// Without a write the database does not contradict it.
func TestAnOldMasterCannotSayThatThereIsNothingToDo(t *testing.T) {
	website := userlog.DeviceID(uuid.New())
	link := actor.RegisterDevice{Device: website, Kind: commonv1.DeviceKind_DEVICE_KIND_WEB}
	for _, c := range []struct {
		name string
		op   func(w *world) actor.Op
		done func(w *world) bool // it has had its effect
	}{
		{"the copy of an own message",
			func(w *world) actor.Op { return w.ownMessage(uuid.NewString()) },
			func(w *world) bool { return w.saved() == 1 }},
		{"a chat is deleted",
			func(w *world) actor.Op {
				return actor.DeleteChat{Op: uuid.NewString(), Device: w.phone.String(), Chat: userlog.Direct(uuid.NewString()), UpToMs: 5}
			},
			func(w *world) bool { return w.saved() == 1 }},
		{"a website logs out",
			func(w *world) actor.Op {
				return actor.UserEvent{Event: &userv1.UserEvent{Meta: &commonv1.EventMeta{EventId: uuid.NewString()}, UserId: w.owner.String(),
					Change: &userv1.UserEvent_DeviceLoggedOut{DeviceLoggedOut: &userv1.DeviceLoggedOut{DeviceId: website.String()}}}}
			},
			func(w *world) bool {
				l, err := w.store.Load(context.Background(), w.owner)
				return err == nil && l.Devices[website.String()].GetState() == chatv1.DeviceRowState_DEVICE_ROW_STATE_LOGGED_OUT
			}},
	} {
		for name, asked := range map[string]bool{"without ZooKeeper": false, "with ZooKeeper": true} {
			t.Run(c.name+"/"+name, func(t *testing.T) {
				run(t, func(t *testing.T, w *world) {
					w.fix(userlog.Fixes{ConfirmSkips: asked})
					w.store.Around = func(operation string, do func() error) error {
						if operation == "confirm" {
							time.Sleep(3 * time.Millisecond)
						}
						return do()
					}
					w.must(actor.Wake{}) // the old master has the log in memory
					second := w.master(2)
					defer second.Close()
					if _, err := second.Do(t.Context(), w.owner, link); err != nil {
						t.Fatal(err)
					}
					op := c.op(w)
					_, err := w.actors.Do(t.Context(), w.owner, op)
					if _, copied := op.(actor.Append); !asked && !(copied && w.journal()) { // a plain write always asks
						if err != nil || c.done(w) {
							t.Errorf("the old master answers %v: this shows nothing", err)
						}
						return
					}
					if !errors.Is(err, actor.ErrUnavailable) {
						t.Errorf("the old master answers %v", err)
					}
					// Whoever asked tries again.
					if _, err := second.Do(t.Context(), w.owner, op); err != nil || !c.done(w) {
						t.Errorf("the new master answers %v", err)
					}
				})
			})
		}
	}
}

// Only the answer waits for ZooKeeper: not the actor, and not the other requests.
func TestAnActorDoesNotWaitForZooKeeper(t *testing.T) {
	run(t, func(t *testing.T, w *world) {
		answers := make(chan error)
		asked := 0
		w.confirm = func(ctx context.Context, _ int64) error {
			asked++
			select {
			case err := <-answers:
				return err
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		w.fix(userlog.Fixes{ConfirmSkips: true})
		w.must(actor.Wake{})
		reads := 0
		w.store.Around = func(_ string, do func() error) error { reads++; return do() }
		wait, err := w.actors.Start(t.Context(), w.owner, w.ownMessage(uuid.NewString()))
		if err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if asked != 1 || reads != 0 {
			t.Errorf("ZooKeeper was asked %d times, the database %d times", asked, reads)
		}
		w.send(newSender()) // goes on
		answers <- nil
		if _, err := wait(); err != nil {
			t.Error(err)
		}
		// The server stops while an answer waits.
		if wait, err = w.actors.Start(t.Context(), w.owner, w.ownMessage(uuid.NewString())); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		w.actors.Close()
		if _, err := wait(); !errors.Is(err, actor.ErrUnavailable) {
			t.Errorf("after the stop: %v", err)
		}
		w.actors = w.master(2)
	})
}

// Two switches need ZooKeeper, and neither turns on the other.
func TestWhoAsksZooKeeper(t *testing.T) {
	for mode, split := range modes {
		if split.Journal {
			continue // see TestWhatTheJournalCosts
		}
		for _, skips := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, skips %v", mode, skips), func(t *testing.T) {
				runPlainMode(t, mode, func(t *testing.T, w *world, c *calls) {
					w.fix(userlog.Fixes{ConfirmSkips: skips})
					w.send(newSender()) // sets numbers for ticks aside
					want := func(after string, asked int) {
						t.Helper()
						synctest.Wait()
						if n := c.count("confirm"); n != asked {
							t.Errorf("%s: ZooKeeper was asked %d times, want %d", after, n, asked)
						}
						c.reset()
					}
					time.Sleep(time.Second)
					want("a message and its finished task", 0)

					w.must(tick(uuid.NewString()))
					if plain := c.count("write_plain") == 1 && c.count("write") == 0; plain != split.Receipts {
						t.Errorf("a tick was saved by %v", c.n)
					}
					if split.Receipts {
						want("a tick", 1)
					} else {
						want("a tick in a batch", 0)
					}

					w.must(w.ownMessage(uuid.NewString()))
					if skips {
						want("nothing to save", 1)
					} else {
						want("nothing to save", 0)
					}

					w.ackAll("c1")
					w.nothingLeft("c1")
					want("an ack and the stop", 0)
				})
			})
		}
	}
}

// ZooKeeper does not confirm the master, although nobody has replaced it. The log
// is loaded again without a request, so that waiting work goes on.
func TestNotConfirmed(t *testing.T) {
	for _, what := range []string{"ticks", "nothing to save"} {
		t.Run(what, func(t *testing.T) {
			runPlain(t, func(t *testing.T, w *world, c *calls) {
				w.fix(userlog.Fixes{ConfirmSkips: true})
				w.set(func() { w.down = true })
				message := w.send(newSender()) // its copy waits for Kafka
				synctest.Wait()
				copies := w.sent("Copy")
				c.reset()
				c.next("confirm", func(func() error) error { return actor.ErrUnknown })
				id, op := uuid.NewString(), actor.Append{}
				if op = tick(id); what != "ticks" {
					op = w.ownMessage(id)
				}
				if _, err := w.actors.Do(t.Context(), w.owner, op); !errors.Is(err, actor.ErrUnavailable) {
					t.Errorf("answered with %v", err)
				}
				w.set(func() { w.down = false })
				time.Sleep(10 * time.Second)
				synctest.Wait()
				if c.count("claim") != 1 || c.count("load") != 1 || c.count("load_plain") != 1 {
					t.Errorf("%v, want one more load", c.n)
				}
				w.wantOnce("c1", message)
				if what == "ticks" {
					w.wantOnce("c1", id) // they were saved
				}
				if n := w.sent("Copy") - copies; n != 1 {
					t.Errorf("%d copies went to Kafka afterwards", n)
				}
				w.nothingLeft("c1")
			})
		})
	}
}

// The ring has changed, and the user belongs to another shard, whose master has the
// log already. This server has a new number, too, and a higher one. ZooKeeper
// confirms it: nobody has replaced this server in its own shard. So an actor that
// still runs here must not claim the user with it. Its tick would be saved where the
// other master does not look again, and that one could not write any more either.
func TestAUserMovesToAnotherShard(t *testing.T) {
	for _, tt := range []struct {
		mode  string
		fixes userlog.Fixes
		asks  bool // which shard has the user; without Confirm nothing changes
	}{
		{"off", userlog.Fixes{}, false},
		{"progress", userlog.Fixes{}, false},
		{"receipts", userlog.Fixes{}, true},
		{"all", userlog.Fixes{}, true},
		{"off", userlog.Fixes{ConfirmSkips: true}, true},
	} {
		for _, loaded := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, skips %v, loaded %v", tt.mode, tt.fixes.ConfirmSkips, loaded), func(t *testing.T) {
				runPlainMode(t, tt.mode, func(t *testing.T, w *world, c *calls) {
					w.actors.Close()
					w.config.Limits.Fixes = tt.fixes
					var number, asked atomic.Int64
					number.Store(1)
					here := w.mastership(1)
					here.Current = func() (int64, bool) { return number.Load(), true }
					here.Confirm = func(_ context.Context, epoch int64) error {
						if epoch != number.Load() {
							return errors.New("replaced")
						}
						return nil
					}
					here.Owns = func(_ userlog.UserID, epoch int64) bool { asked.Add(1); return epoch == 1 }
					w.actors = w.serve(here)
					if loaded {
						w.send(newSender()) // sets numbers for ticks aside
						time.Sleep(time.Second)
						w.ackAll("c1")
						time.Sleep(time.Second)
					}

					there := w.master(2)
					defer func() { there.Close() }()
					number.Store(3)
					w.connect("c2")
					if _, err := there.Do(t.Context(), w.owner, actor.Attach{Device: w.phone, Route: actor.Route{Server: "s", Conn: "c2"}}); err != nil {
						t.Fatal(err)
					}
					id := uuid.NewString()
					op := tick(id)
					if tt.fixes.ConfirmSkips {
						op = w.ownMessage(id)
					}
					_, err := w.actors.Do(t.Context(), w.owner, op) // it was on its way to this server
					time.Sleep(time.Second)
					synctest.Wait()
					if !tt.asks {
						if asked.Load() != 0 {
							t.Error("the actor asks for the shard of the user")
						}
						return
					}
					if !errors.Is(err, actor.ErrUnavailable) || w.actors.Has(w.owner) {
						t.Errorf("answered with %v, goes on: %v", err, w.actors.Has(w.owner))
					}

					w.actors, there = there, w.actors
					w.must(op)
					message := w.send(newSender())
					synctest.Wait()
					if !tt.fixes.ConfirmSkips {
						w.wantOnce("c2", id)
					}
					w.wantOnce("c2", message)
				})
			})
		}
	}
}
