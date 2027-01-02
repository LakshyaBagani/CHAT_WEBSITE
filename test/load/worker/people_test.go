package worker

import (
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/audit"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/fake"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/fleet"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/phone"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/stats"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/talk"
)

// ledger is what the backend has saved: the truth about what people did.
type ledger struct {
	mu     sync.Mutex
	saved  []fake.Saved
	byID   map[string]fake.Saved
	frames map[string]int
	typing []fake.Frame
	state  map[string]bool // user to whether the app is in front
	wrong  []string        // somebody who did something with the phone away
}

func (l *ledger) on(b *fake.Backend) {
	l.byID, l.frames, l.state = map[string]fake.Saved{}, map[string]int{}, map[string]bool{}
	b.Reads = true
	b.OnSave = func(s fake.Saved) {
		l.mu.Lock()
		defer l.mu.Unlock()
		l.saved = append(l.saved, s)
		l.byID[s.ID] = s
	}
	b.OnFrame = func(f fake.Frame) {
		l.mu.Lock()
		defer l.mu.Unlock()
		l.frames[f.Type]++
		switch f.Type {
		case "hello":
			l.state[f.User] = true
		case "app.state":
			l.state[f.User] = f.Data["open"] == true
		case "typing":
			l.typing = append(l.typing, f)
		case "chat.read":
			if !l.state[f.User] {
				l.wrong = append(l.wrong, f.Type)
			}
		}
	}
}

func holds(s fake.Saved, kind string) map[string]any {
	m, _ := s.Content[kind].(map[string]any)
	return m
}

func text(m map[string]any, name string) string { s, _ := m[name].(string); return s }

// check goes through everything in the order in which it was saved, and looks that
// each action had its reason.
func (l *ledger) check(t *testing.T) (did map[string]int) {
	t.Helper()
	l.mu.Lock()
	defer l.mu.Unlock()
	did = map[string]int{}
	type mark struct{ by, target string }
	emoji, gone, texts := map[mark]string{}, map[string]bool{}, map[string][]fake.Saved{}
	at := map[string]int{}
	for i, s := range l.saved {
		at[s.ID] = i
	}
	// got: the message was saved before, and this person was one of those who get it.
	got := func(i int, who, id string) (fake.Saved, bool) {
		m, ok := l.byID[id]
		return m, ok && at[id] < i && slices.Contains(m.To, who)
	}
	sameChat := func(a, b fake.Saved) bool { return a.Chat == b.Chat || a.Chat == b.User && b.Chat == a.User }
	for i, s := range l.saved {
		if r := holds(s, "reaction"); r != nil {
			k := mark{s.User, text(r, "target_id")}
			target, ok := got(i, s.User, k.target)
			if !ok || !sameChat(s, target) || holds(target, "text") == nil && holds(target, "media") == nil && holds(target, "gif") == nil {
				t.Errorf("a reaction to what this person has not got: %+v", s)
			}
			before, now := emoji[k], text(r, "emoji")
			switch {
			case now == "" && before == "", now != "" && now == before:
				t.Errorf("a change of a reaction that is not there: %q to %q", before, now)
			case now == "":
				did["unreact"]++
			case before == "":
				did["react"]++
			default:
				did["rereact"]++
			}
			emoji[k] = now
			continue
		}
		if e, d := holds(s, "edit"), holds(s, "delete"); e != nil || d != nil {
			id := text(e, "target_id") + text(d, "target_id")
			target, ok := l.byID[id]
			if !ok || at[id] >= i || target.User != s.User || target.Chat != s.Chat || gone[id] {
				t.Errorf("a change of something else than an own message: %+v", s)
			}
			if d != nil {
				gone[id] = true
				did["delete"]++
			} else {
				did["edit"]++
			}
			continue
		}
		did["original"]++
		if r := holds(s, "reply_to"); r != nil {
			did["reply"]++
			target, ok := got(i, s.User, text(r, "message_id"))
			if !ok || !sameChat(s, target) || target.User != text(r, "sender_id") {
				t.Errorf("a reply to what this person has not got: %+v", s)
			}
		}
		said := text(holds(s, "text"), "text")
		if s.Content["forwarded"] == true {
			did["forward"]++
			if !slices.ContainsFunc(texts[said], func(m fake.Saved) bool { return slices.Contains(m.To, s.User) }) {
				t.Errorf("a forward of what this person has not got: %+v", s)
			}
		}
		texts[said] = append(texts[said], s)
	}
	if len(l.wrong) > 0 {
		t.Errorf("%d times somebody read with the phone away", len(l.wrong))
	}
	return did
}

// busyDay has so many actions that a short run sees all kinds.
func busyDay() *talk.Profile {
	p := talk.Daily(5)
	p.React, p.Rereact, p.Unreact, p.Edit, p.Delete, p.Reply, p.Forward = 0.4, 0.3, 0.3, 0.06, 0.04, 0.3, 0.1
	return p
}

// agrees compares the windows, the audit and the backend.
func agrees(t *testing.T, r *audit.Report, windows []stats.Window, did map[string]int, planned int64) {
	t.Helper()
	if r.Verdict != audit.Pass || r.Planned != planned || r.Confirmed != planned {
		t.Fatalf("want %d messages: %+v", planned, r)
	}
	for _, name := range []string{phone.Due, phone.Confirmed} {
		if n := sum(windows, name); n != planned {
			t.Errorf("%s: %d, want %d without the actions", name, n, planned)
		}
	}
	if due := sum(windows, phone.CopiesDue); due != r.Expected || due != r.Arrived || due != sum(windows, phone.Copies) {
		t.Errorf("%d copies are due, %d expected, %d arrived and %d shown", due, r.Expected, r.Arrived, sum(windows, phone.Copies))
	}
	var actions, originals int64
	for _, f := range talk.Families() {
		a := r.Families[f.String()]
		if a == nil {
			a = &audit.Family{}
		}
		if due, done := sum(windows, "due_"+f.String()), sum(windows, "confirmed_"+f.String()); due != a.Planned || done != a.Confirmed || a.Missing != 0 {
			t.Errorf("%s: %d due and %d confirmed in the windows, %+v in the audit", f, due, done, a)
		}
		if f.Action() {
			actions += a.Confirmed
		} else {
			originals += a.Confirmed
		}
		if n, ok := did[f.String()]; ok && int64(n) != a.Confirmed {
			t.Errorf("%s: the backend has saved %d, the audit knows %d", f, n, a.Confirmed)
		}
		var ticks stats.Dist
		for _, w := range windows {
			ticks.Merge(w.Times["tick_"+f.String()])
		}
		if a.Confirmed > 0 && (ticks.N() == 0 || a.Bytes == 0 && f != talk.Unreact && f != talk.Delete) {
			t.Errorf("%s has no times or bytes: %+v", f, a)
		}
	}
	forwards := sum(windows, phone.ForwardsSent)
	if n := sum(windows, phone.RepliesSent); n != int64(did["reply"]) || forwards != int64(did["forward"]) {
		t.Errorf("%d replies and %d forwards in the windows, but %v", n, forwards, did)
	}
	var texts int64
	for _, c := range talk.Daily(5).Texts {
		texts += sum(windows, phone.TextsDue+c.Name)
	}
	if want := sum(windows, "due_"+talk.Text.String()) - forwards; texts != want {
		t.Errorf("%d new texts in the classes of lengths, want %d", texts, want)
	}
	if actions != sum(windows, phone.ActionsConfirmed) || actions != sum(windows, phone.ActionsDue) || originals != planned {
		t.Errorf("%d actions and %d messages in the families", actions, originals)
	}
	for _, name := range []string{"skipped", "gaps", "problems", "refused", phone.ActionsRefused} {
		if n := sum(windows, name); n != 0 {
			t.Errorf("%s: %d", name, n)
		}
	}
}

// arrive lets everybody come before they write: who is new writes nothing for ten
// seconds, and until then the first two users would have to write everything.
func arrive(users int) plan.Stage {
	return plan.Stage{Name: "arrive", Phase: plan.Rising, Hold: joinedFor, Level: plan.Level{Users: users, Senders: users / 2, Sends: plan.Probe}}
}

func dayCrew(t *testing.T, shape fleet.Shape, day *talk.Profile) (*crew, *ledger) {
	t.Helper()
	if testing.Short() {
		t.Skip("takes half a minute")
	}
	t.Parallel()
	b, l := fake.New(), &ledger{}
	l.on(b)
	return crewWith(t, shape, day, b), l
}

func TestW10W17ReactionsRepliesForwardsEditsDeletes(t *testing.T) {
	c, l := dayCrew(t, fleet.Shape{Seed: 5, Users: 120, Pool: 60, Chats: 2, Toggle: 2}, busyDay())
	c.sleep(c.follow(arrive(120), plan.Stage{Name: "all", Hold: 25 * time.Second, Level: plan.Level{Users: 120, Senders: 100, Sends: 30}}))
	r, windows := c.finish()
	did := l.check(t)
	planned := int64(Number(c.base))
	agrees(t, r, windows, did, planned)
	for _, kind := range []string{"react", "rereact", "unreact", "edit", "delete", "reply", "forward"} {
		if did[kind] == 0 {
			t.Errorf("no %s in the whole run", kind)
		}
	}
	it, asked := busyDay(), map[string]int{}
	for n := range uint64(planned) {
		if what := it.Item(n); what.Reply {
			asked["reply"]++
		} else if what.Forward {
			asked["forward"]++
		}
	}
	pair := 7 // messages of the first two users, which hold no reply
	for _, kind := range []string{"reply", "forward"} {
		if n := did[kind] + int(sum(windows, kind+"_missed")); n > asked[kind] || n < asked[kind]-pair {
			t.Errorf("%s: %d sent and %d missed, want %d in all", kind, did[kind], sum(windows, kind+"_missed"), asked[kind])
		}
	}
	t.Logf("%v, missed: %d replies, %d forwards, %d actions; %d reads, typing %d, put away %d", did, sum(windows, "reply_missed"), sum(windows, "forward_missed"),
		sum(windows, "action_missed"), sum(windows, phone.Reads), len(l.typing), sum(windows, "put_away"))
}

// Many react in a big group at the same moment, answers get lost, and all
// connections break.
func TestW12ReactionsInABusyGroup(t *testing.T) {
	c, l := dayCrew(t, fleet.Shape{Seed: 5, Users: 150, Pool: 60, Chats: 3, Hot: []int{60}}, busyDay())
	c.backend.Break(fake.Faults{Mute: 40})
	end := c.follow(arrive(150), plan.Stage{Name: "skew", Hold: 20 * time.Second, Drill: plan.Skew, Level: plan.Level{Users: 150, Senders: 120, Sends: 40}})
	c.sleep(c.start.Add(15 * time.Second))
	c.backend.CutAll()
	c.sleep(c.start.Add(23 * time.Second))
	c.backend.CutAll()
	c.sleep(end)
	r, windows := c.finish()
	did := l.check(t)
	agrees(t, r, windows, did, int64(Number(c.base)))
	if did["react"] == 0 || did["rereact"] == 0 || did["unreact"] == 0 || sum(windows, phone.Lost) < 200 {
		t.Errorf("%v, %d connections were lost", did, sum(windows, phone.Lost))
	}
}

// Everything together, with people who come in turns and with a lost backend.
func TestW18AWholeDayWithAFailure(t *testing.T) {
	day := talk.Daily(5)
	c, l := dayCrew(t, fleet.Shape{Seed: 5, Users: 180, Pool: 80, Chats: 3, Toggle: 2, Turn: 3 * time.Second, Daily: true}, day)
	level := func(senders int, sends float64) plan.Level {
		return plan.Level{Users: 180, Senders: senders, Sends: sends}
	}
	end := c.follow(arrive(180),
		plan.Stage{Name: "up", Phase: plan.Rising, Ramp: 5 * time.Second, Hold: 10 * time.Second, Level: level(90, 40)},
		plan.Stage{Name: "burst", Phase: plan.Rising, Hold: 5 * time.Second, Level: level(150, 80)},
		plan.Stage{Name: "calm", Phase: plan.Throughput, Hold: 15 * time.Second, Level: level(90, 40)},
	)
	for _, w := range c.workers { // files as for a thousand times as many people
		f := w.play.people.files
		f.mu.Lock()
		f.often = [2]float64{1000, 2000}
		f.mu.Unlock()
	}
	c.sleep(c.start.Add(12 * time.Second)) // all have come
	looks, online, away := 0, 0, 0
	for ; time.Now().Before(c.start.Add(20 * time.Second)); looks++ {
		for _, w := range c.workers {
			n, _ := w.play.count()
			online, away = online+n, away+w.play.away(time.Now())
		}
		c.sleep(time.Now().Add(50 * time.Millisecond))
	}
	// There are four places for guests, and each is empty for a quarter of the time.
	if seen, all := float64(online)/float64(looks), float64(online+away)/float64(looks); seen > 179.6 || all < 179.5 || all > 180.5 {
		t.Errorf("%.1f of 180 were online, and %.1f with those who were away on purpose", seen, all)
	}
	c.backend.CutAll()
	c.backend.Break(fake.Faults{Mute: 100})
	c.sleep(end)
	most := c.mostInAMinute(l)
	r, windows := c.finish()
	did := l.check(t)
	agrees(t, r, windows, did, int64(Number(c.base)))
	if r.Families["photo"] == nil || r.Families["photo"].Copies == 0 || sum(windows, filesSent) == 0 || sum(windows, filesOpened) == 0 || sum(windows, filesBroken) != 0 {
		t.Errorf("%d files were sent, %d opened and %d broken", sum(windows, filesSent), sum(windows, filesOpened), sum(windows, filesBroken))
	}
	if did["react"] == 0 || sum(windows, phone.Reads) == 0 || len(l.typing) == 0 || most > 30 {
		t.Errorf("%v, %d reads, %d times typing, up to %d messages of one person in a minute", did, sum(windows, phone.Reads), len(l.typing), most)
	}
	t.Logf("%d files due, %d sent, %d late, %d failed", sum(windows, filesDue), sum(windows, filesSent), sum(windows, filesLate), sum(windows, filesFailed))
	t.Logf("%v, missed: %d replies, %d forwards, %d actions; %d reads, typing %d, put away %d, up to %d by one person", did, sum(windows, "reply_missed"),
		sum(windows, "forward_missed"), sum(windows, "action_missed"), sum(windows, phone.Reads), len(l.typing), sum(windows, "put_away"), most)
}

// mostInAMinute is how much one person has written in the whole run, which is
// shorter than a minute.
func (c *crew) mostInAMinute(l *ledger) (most int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	by := map[string]int{}
	for _, s := range l.saved {
		by[s.User]++
		most = max(most, by[s.User])
	}
	return most
}

// Somebody types before a message, and it still goes out at its own time.
func TestTypingDoesNotMoveAMessage(t *testing.T) {
	day := talk.Daily(5)
	day.Typing = 1
	c, l := dayCrew(t, fleet.Shape{Seed: 5, Users: 40, Chats: 1}, day)
	c.sleep(c.follow(arrive(40), plan.Stage{Name: "all", Hold: 20 * time.Second, Level: plan.Level{Users: 40, Senders: 30, Sends: 5}}))
	_, windows := c.finish()
	first := map[string]time.Time{} // of typing, by the person and the chat
	for _, f := range l.typing {
		k := f.User + text(f.Data["chat"].(map[string]any), "id")
		if _, ok := first[k]; !ok {
			first[k] = f.At
		}
	}
	before := 0
	for _, s := range l.saved {
		if at, ok := first[s.User+s.Chat]; ok && at.Before(s.At) {
			before++
		}
	}
	if before < len(l.saved)*7/10 { // not the first two users, and not those of the first second
		t.Errorf("only %d of %d messages were typed before", before, len(l.saved))
	}
	var behind stats.Dist
	for _, w := range windows {
		behind.Merge(w.Times[phone.Behind])
	}
	if behind.Millis(0.5) > 20 {
		t.Errorf("messages are %v ms behind their time", behind.Millis(0.5))
	}
	if l.frames["typing"] == 0 || !slices.ContainsFunc(l.typing, func(f fake.Frame) bool { return f.Data["kind"] == "stopped" }) {
		t.Error("nobody types without a message")
	}
}

// A controller that was replaced can ask, but not lead. The workers stop without
// a controller, and never write later what they have missed.
func TestW15TheOldControllerLeadsNoMore(t *testing.T) {
	day := talk.Daily(5)
	t.Parallel()
	c := crewWith(t, fleet.Shape{Seed: 5, Users: 10, Chats: 1}, day, fake.New())
	w, old := c.workers[0], c.clients[0]
	w.haltAfter, w.endAfter = 2*time.Second, 5*time.Second
	level := plan.Level{Users: 10, Senders: 8, Sends: 20}
	c.follow(plan.Stage{Name: "all", Hold: time.Hour, Level: level})
	newer := NewClient(old.url, token)
	newer.Generation = 1
	if _, err := newer.Windows(t.Context(), 0); err != nil {
		t.Fatal(err)
	}
	more := Command{Index: 5, Stage: plan.Stage{Name: "more", Hold: time.Hour, Level: level}, Before: level, Start: c.start.Add(time.Hour), Base: 72_000}
	for name, err := range map[string]error{
		"follow": old.Follow(t.Context(), []Command{more}), "drain": old.Drain(t.Context(), 0), "finish": old.Finish(t.Context()),
		"prepare": old.Prepare(t.Context(), w.setup),
	} {
		if !errors.Is(err, ErrOrder) {
			t.Errorf("%s of the old controller: %v", name, err)
		}
	}
	if err := newer.Follow(t.Context(), []Command{more}); err != nil {
		t.Errorf("the new controller: %v", err)
	}
	// Only the old one asks from now on. That does not keep the run going.
	halted := time.Time{}
	for end := time.Now().Add(20 * time.Second); w.Status().State != Finished; time.Sleep(50 * time.Millisecond) {
		s, err := old.Status(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if s.Halted != "" && halted.IsZero() {
			halted = time.Now()
		}
		if time.Now().After(end) {
			t.Fatal("the run goes on without a controller")
		}
	}
	r, windows := c.audit()
	seconds := halted.Sub(c.start).Seconds()
	if r.Verdict != audit.Pass || halted.IsZero() || float64(r.Planned) > 20*(seconds+1) || sum(windows, "skipped") == 0 {
		t.Errorf("stopped after %.1f s: %+v", seconds, r)
	}
	// Another run begins with its first controller again.
	setup := w.setup
	setup.Run = 10
	if err := old.Prepare(t.Context(), setup); err != nil {
		t.Error(err)
	}
}

// Without names, the services do work that real people do not cause.
func TestEverybodyHasAName(t *testing.T) {
	t.Parallel()
	b := fake.New()
	crewWith(t, fleet.Shape{Seed: 5, Users: 10, Chats: 1}, talk.Daily(5), b)
	names := map[string]bool{}
	for _, name := range b.Names() {
		names[name] = true
	}
	if len(names) != 10 || names[""] {
		t.Errorf("10 people have the names %v", names)
	}
}
