package bkstore

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/cockroachdb/pebble/v2"
	"github.com/google/uuid"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/actor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/shardroute"
)

// What happens to an open range when its server becomes master again, or somebody else does.

// lines are the lines of a log.
type lines struct {
	mu  sync.Mutex
	all bytes.Buffer
}

func (l *lines) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.all.Write(p)
}

func (l *lines) log() *slog.Logger { return slog.New(slog.NewJSONHandler(l, nil)) }

// with returns the lines with this message.
func (l *lines) with(t *testing.T, message string) (list []map[string]any) {
	t.Helper()
	l.mu.Lock()
	defer l.mu.Unlock()
	for line := range strings.Lines(l.all.String()) {
		fields := map[string]any{}
		if err := json.Unmarshal([]byte(line), &fields); err != nil {
			t.Fatal(err)
		}
		if fields["msg"] == message {
			list = append(list, fields)
		}
	}
	return list
}

// waits says whether the sweep of a master finds this user.
func waits(ctx context.Context, r *Range, epoch int64, u userlog.UserID) (found bool, err error) {
	err = r.Hinted(ctx, shardroute.SlotOf(uuid.UUID(u)), epoch, func(other userlog.UserID) { found = found || other == u })
	return found, err
}

// leaveWork saves a message for a user and a hint that there is work for him.
func (o owner) leaveWork(u userlog.UserID) {
	o.t.Helper()
	o.save(u, uuid.NewString(), "text", time.Now())
	if err := o.PutHint(o.t.Context(), u, o.epoch); err != nil {
		o.t.Fatal(err)
	}
}

// open1 returns the open term.
func (o owner) open1() *term {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.term
}

// A server is master, then another one, and then the first one again. Nobody connects in
// that time, so the first one has written nothing since. Its sweep must find the work that
// the other one has left. It is the manifest's generation that counts: the name of the
// owner is the same each time.
func TestAMasterThatComesBackFindsTheWorkOfTheOther(t *testing.T) {
	for name, before := range map[string]func(owner, userlog.UserID){
		"it never wrote": func(o owner, u userlog.UserID) {
			if found, err := waits(t.Context(), o.Range, 1, u); found || err != nil {
				t.Errorf("before all it finds work: %v, %v", found, err)
			}
		},
		"it had other users": func(o owner, _ userlog.UserID) { o.leaveWork(userlog.UserID(uuid.New())) },
	} {
		t.Run(name, func(t *testing.T) {
			f, u := newFake(1), userlog.UserID(uuid.New())
			one := newOwner(t, f, 1, Options{Owner: "chat"})
			before(one, u)
			old := one.open1()
			two := newOwner(t, f, 2, Options{Owner: "chat"})
			two.leaveWork(u)
			two.Close()
			if one.open1() != old {
				t.Fatal("the first one knows already that it was replaced, so this shows nothing")
			}
			one.epoch = 3
			if found, err := waits(t.Context(), one.Range, 3, u); !found || err != nil {
				t.Errorf("its first sweep finds the work: %v, %v", found, err)
			}
			if n := len(one.texts(u)); n != 1 {
				t.Errorf("%d messages are there, not 1", n)
			}
		})
	}
}

// As above, but phones are connected: claims open the range while the first sweep runs. If
// the sweep had the old state, it would end without the work of the other one.
func TestAClaimDuringTheFirstSweep(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newFake(1)
		one := newOwner(t, f, 1, Options{})
		var users []userlog.UserID
		for range 20 {
			users = append(users, userlog.UserID(uuid.New()))
			one.leaveWork(users[len(users)-1])
			if err := one.DeleteHints(t.Context(), users[len(users)-1], 1); err != nil {
				t.Fatal(err)
			}
		}
		two := newOwner(t, f, 2, Options{})
		for _, u := range users {
			two.leaveWork(u)
		}
		one.epoch = 3
		var all sync.WaitGroup
		for _, u := range users {
			all.Go(func() {
				if found, err := waits(t.Context(), one.Range, 3, u); !found || err != nil {
					t.Errorf("the sweep: %v, %v", found, err)
				}
			})
			all.Go(func() { one.claim(u) })
		}
		all.Wait()
	})
}

// As above, but the first call is a read, which names no number. The server itself knows
// its number, and while it knows of none, it can still read what it had.
func TestAReadAfterTheReturnSeesTheWorkOfTheOther(t *testing.T) {
	f, u := newFake(1), userlog.UserID(uuid.New())
	var number atomic.Int64
	number.Store(1)
	one := newOwner(t, f, 1, Options{Epoch: number.Load})
	one.leaveWork(u)
	two := newOwner(t, f, 2, Options{})
	two.leaveWork(u)
	reads := func() int {
		list, err := one.Messages(t.Context(), u, 0, maxSeq, 1000)
		if err != nil {
			t.Fatal(err)
		}
		return len(list)
	}
	number.Store(0)
	if n := reads(); n != 1 {
		t.Errorf("while it loses the shard it reads %d messages, not the 1 that it knows", n)
	}
	number.Store(3)
	if n := reads(); n != 2 {
		t.Errorf("as the master again it reads %d messages, not 2", n)
	}
}

// After a change of the ring a master gets a new number for the same term. It goes on with
// what it has: to load all of it again would stop the shard for a long time.
func TestANewNumberForTheSameTermLoadsNothing(t *testing.T) {
	var said lines
	h, u := &hookedNode{Ledgers: newFake(1)}, userlog.UserID(uuid.New())
	o := newOwner(t, h, 1, Options{Log: said.log()})
	o.leaveWork(u)
	before, reads := o.open1(), h.reads.Load()
	var all sync.WaitGroup
	for range 50 { // all actors come at once
		all.Go(func() {
			if found, err := waits(t.Context(), o.Range, 7, u); !found || err != nil {
				t.Errorf("a sweep with the new number: %v, %v", found, err)
			}
		})
	}
	all.Wait()
	o.epoch = 7
	if n := len(o.texts(u)); n != 1 || o.open1() != before {
		t.Errorf("%d messages are there, and the term is the same: %v", n, o.open1() == before)
	}
	if n := len(said.with(t, "bookkeeper: a range is read")); n != 1 {
		t.Errorf("the range was read %d times", n)
	}
	if n := h.reads.Load() - reads; n != 1 {
		t.Errorf("the manifest was read %d times for one new number", n)
	}
}

// hookedNode calls after when the manifest was read.
type hookedNode struct {
	Ledgers
	after atomic.Pointer[func()]
	reads atomic.Int64
}

func (h *hookedNode) Node(ctx context.Context, path string) ([]byte, int32, error) {
	h.reads.Add(1)
	data, version, err := h.Ledgers.Node(ctx, path)
	if f := h.after.Swap(nil); f != nil {
		(*f)()
	}
	return data, version, err
}

// Somebody takes over after this server has found the manifest unchanged, and before it goes
// on. Its next write fails, and then it loads what the other one has saved.
func TestSomebodyTakesOverAfterTheLookAtTheManifest(t *testing.T) {
	f, u := newFake(1), userlog.UserID(uuid.New())
	h := &hookedNode{Ledgers: f}
	one := newOwner(t, h, 1, Options{})
	one.claim(u)
	old := one.open1()
	two := newOwner(t, f, 2, Options{})
	hook := func() { two.leaveWork(u) }
	h.after.Store(&hook)
	if _, err := waits(t.Context(), one.Range, 3, u); err != nil {
		t.Fatal(err)
	}
	if one.open1() != old {
		t.Fatal("it did not go on, so this shows nothing")
	}
	if _, err := one.Claim(t.Context(), u, 3, actor.ClaimOptions{}); !errors.Is(err, actor.ErrUnknown) {
		t.Errorf("the next write ends with %v", err)
	}
	one.epoch = 3
	if found, err := waits(t.Context(), one.Range, 3, u); !found || err != nil || len(one.texts(u)) != 1 {
		t.Errorf("then it finds the work: %v, %v, and %d messages", found, err, len(one.texts(u)))
	}
}

// Without an answer from ZooKeeper nobody knows whether the old state is good. An error is
// right then, and never an empty answer.
func TestWithoutTheManifestAnOldStateIsNotUsed(t *testing.T) {
	f, u := newFake(1), userlog.UserID(uuid.New())
	var away atomic.Bool
	f.fates = func(_ *rand.Rand, operation string) fate {
		if operation == "node" && away.Load() {
			return failsFirst
		}
		return works
	}
	one := newOwner(t, f, 1, Options{})
	one.claim(u)
	newOwner(t, f, 2, Options{}).leaveWork(u)
	away.Store(true)
	for range 3 {
		if found, err := waits(t.Context(), one.Range, 3, u); !errors.Is(err, errLost) {
			t.Errorf("without ZooKeeper a sweep says %v, %v", found, err)
		}
	}
	away.Store(false)
	if found, err := waits(t.Context(), one.Range, 3, u); !found || err != nil {
		t.Errorf("with ZooKeeper it finds the work: %v, %v", found, err)
	}
}

// Without ZooKeeper a server cannot look whether it still has its shards. That is no reason
// to give them up: as long as nobody else has one, its writes work.
func TestWithoutZooKeeperAShardIsKept(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f, u := newFake(1), userlog.UserID(uuid.New())
		var away atomic.Bool
		f.fates = func(_ *rand.Rand, operation string) fate {
			if operation == "node" && away.Load() {
				return failsFirst
			}
			return works
		}
		one := newOwner(t, f, 1, Options{})
		one.leaveWork(u)
		before := one.open1()
		away.Store(true)
		time.Sleep(10 * lookForOwner)
		one.leaveWork(u)
		if one.open1() != before {
			t.Error("it gave up a shard that it still has")
		}
		away.Store(false)
		time.Sleep(10 * lookForOwner)
		if n := len(one.texts(u)); n != 2 || one.open1() != before {
			t.Errorf("%d messages are there, not 2, and the term is the same: %v", n, one.open1() == before)
		}
	})
}

// A call with a higher number comes while the range is opened for a lower one. Meanwhile
// somebody else was the owner.
func TestAnOpeningForALowerNumberIsNotEnough(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		slow, u := slowHistory(t, 10*time.Second, 0)
		one := newOwner(t, slow, 2, Options{})
		var all sync.WaitGroup
		all.Go(func() {
			if _, err := waits(t.Context(), one.Range, 2, u); !errors.Is(err, actor.ErrNewerMaster) {
				t.Errorf("the one with the lower number hears %v", err)
			}
		})
		time.Sleep(15 * time.Second) // it reads
		two := newOwner(t, slow.Ledgers, 3, Options{})
		two.leaveWork(u)
		if found, err := waits(t.Context(), one.Range, 4, u); !found || err != nil {
			t.Errorf("the one with the higher number: %v, %v", found, err)
		}
		all.Wait()
	})
}

// A server that has lost a shard, and writes nothing any more, gives up what it has of it
// soon. One that still has the shard keeps it, however long nobody writes.
func TestALostShardIsGivenUp(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var said lines
		f, u := newFake(1), userlog.UserID(uuid.New())
		one := newOwner(t, f, 1, Options{Log: said.log()})
		one.leaveWork(u)
		before := one.open1()
		time.Sleep(3 * time.Hour)
		if one.open1() != before {
			t.Error("it gave up a shard that it still has")
		}
		two := newOwner(t, f, 2, Options{})
		two.leaveWork(u)
		time.Sleep(lookForOwner + 2*time.Second)
		if one.open1() != nil {
			t.Error("it still has the state of a shard that it has lost")
		}
		if n := len(said.with(t, "bookkeeper: a range has stopped")); n != 1 {
			t.Errorf("it says so %d times", n)
		}
		if before.st.disk != nil { // with an index
			disk := before.st.disk
			rows, err := disk.x.db.NewIter(&pebble.IterOptions{LowerBound: disk.prefix[:], UpperBound: after(disk.prefix[:])})
			if err != nil {
				t.Fatal(err)
			}
			if rows.First() {
				t.Error("its rows are still on the disk")
			}
			if err := rows.Close(); err != nil {
				t.Error(err)
			}
		}
		if n := len(two.texts(u)); n != 2 {
			t.Errorf("the other one has %d messages, not 2", n)
		}
	})
}

// An open that takes long says every 10 seconds how far it is, also while it stands still.
// A quick one says nothing.
func TestAnOpenSaysHowFarItIs(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const message = "bookkeeper: a range is being opened"
		var said lines
		slow, u := slowHistory(t, 25*time.Second, 2*frameBytes)
		newOwner(t, slow, 2, Options{Log: said.log()}).texts(u) // at least five entries
		time.Sleep(time.Hour)
		list := said.with(t, message)
		if len(list) < 12 || len(list) > 40 {
			t.Fatalf("%d lines, one each 10 seconds would be 12 or a few more", len(list))
		}
		number := func(line map[string]any, name string) float64 { n, _ := line[name].(float64); return n }
		if !slices.IsSortedFunc(list, func(a, b map[string]any) int { return int(number(a, "read") - number(b, "read")) }) {
			t.Error("what was read does not grow")
		}
		last := list[len(list)-1]
		if read, found := number(last, "read"), number(last, "found"); read <= 2*frameBytes || read >= found || number(last, "mb_per_second") <= 0 {
			t.Errorf("the last line says %v", last)
		}

		var quick lines
		newOwner(t, slow.Ledgers, 3, Options{Log: quick.log()}).texts(u)
		time.Sleep(time.Hour)
		if n := len(quick.with(t, message)); n != 0 {
			t.Errorf("a quick one says it %d times", n)
		}
	})
}
