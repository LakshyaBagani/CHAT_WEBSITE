package oracle

import (
	"fmt"
	"testing"
	"time"
)

// history is a correct one, written down by hand: Asha has a phone and a website,
// Ravi a phone, Mira a phone. Asha writes a, b and c to Ravi, and g to the group
// of all three. Everybody gets, shows and reads everything.
type history struct {
	*Log
	clock time.Time
	at    map[string]Position
}

func (h *history) pass(d time.Duration) { h.clock = h.clock.Add(d) }

func (h *history) send(id, prev, to, group string) {
	h.Send(Message{ID: id, Sender: "asha", Device: "asha-phone", To: to, Group: group, Prev: prev})
	h.pass(time.Second)
	h.at[id] = Position{h.clock.UnixMilli(), id}
	h.pass(time.Second)
	h.Answered(id, Saved, h.at[id])
}

func (h *history) get(device string, seq int64, id string) {
	h.Stored(device, id, seq, h.at[id])
	h.Shown(device, id)
}

func (h *history) tick(from, group string, k Kind, upTo string) {
	for _, d := range []string{"asha-phone", "asha-web"} {
		h.Tick(Tick{Device: d, From: from, Group: group, Kind: k, UpTo: h.at[upTo]})
	}
}

func play(steps map[string]func(h *history)) *history {
	h := &history{clock: time.Unix(1_800_000_000, 0), at: map[string]Position{}}
	h.Log = New(func() time.Time { return h.clock })
	for _, d := range [][2]string{{"asha-phone", "asha"}, {"asha-web", "asha"}, {"ravi-phone", "ravi"}, {"mira-phone", "mira"}} {
		h.Link(d[0], d[1])()
		h.Online(d[0], true)
	}
	for _, p := range []string{"asha", "ravi", "mira"} {
		h.Members("all", p, true)()
	}
	h.pass(time.Second)
	do := func(name string, f func()) { // a step, or what a test puts in its place
		if other, ok := steps[name]; ok {
			if other != nil {
				other(h)
			}
		} else {
			f()
		}
		if also := steps["after "+name]; also != nil {
			also(h)
		}
		h.pass(time.Second)
	}
	do("send a", func() { h.send("a", "", "ravi", "") })
	do("send b", func() { h.send("b", "a", "ravi", "") })
	do("send c", func() { h.send("c", "b", "ravi", "") })
	do("send g", func() { h.send("g", "", "", "all") })
	for i, id := range []string{"a", "b", "c", "g"} {
		do("web gets "+id, func() { h.get("asha-web", int64(i+1), id) })
		do("ravi gets "+id, func() { h.get("ravi-phone", int64(i+1), id) })
	}
	do("mira gets g", func() { h.get("mira-phone", 1, "g") })
	do("ravi's tick", func() { h.tick("ravi", "", Delivered, "c") })
	do("group ticks", func() { h.tick("ravi", "all", Delivered, "g"); h.tick("mira", "all", Delivered, "g") })
	do("ravi reads", func() { h.Read("ravi-phone", "a", "b", "c") })
	do("ravi's read tick", func() { h.tick("ravi", "", Read, "c") })
	h.pass(2 * time.Minute)
	do("end", func() {})
	return h
}

var strict = Rules{Audience: MembersThen, Deadline: time.Minute}

func TestACorrectHistory(t *testing.T) {
	for name, steps := range map[string]map[string]func(h *history){
		"as it is": nil,
		"entries and ticks come again": {"after ravi gets b": func(h *history) { h.Stored("ravi-phone", "b", 2, h.at["b"]) },
			"after ravi's tick": func(h *history) { h.tick("ravi", "", Delivered, "a") }},
		"the first answer was lost": {"after send b": func(h *history) { h.Answered("b", Unknown, Position{}); h.Answered("b", Saved, h.at["b"]) }},
		"a refused message": {"after send c": func(h *history) {
			h.Send(Message{ID: "x", Sender: "ravi", Device: "ravi-phone", To: "asha"})
			h.Answered("x", Refused, Position{})
		}},
		"a message without an answer that arrived": {"after send c": func(h *history) {
			h.Send(Message{ID: "x", Sender: "mira", Device: "mira-phone", To: "ravi"})
			h.at["x"] = Position{h.clock.UnixMilli(), "x"}
			h.get("ravi-phone", 9, "x")
		}},
		"somebody leaves while the message is sent, and does not get it": {"send g": func(h *history) {
			done := h.Members("all", "mira", false)
			h.send("g", "", "", "all")
			done()
		}, "mira gets g": nil, "group ticks": func(h *history) { h.tick("ravi", "all", Delivered, "g") }},
		"somebody leaves while the message is sent, and gets it": {"send g": func(h *history) {
			done := h.Members("all", "mira", false)
			h.send("g", "", "", "all")
			done()
		}},
		"a phone that is offline has nothing": {"after send g": func(h *history) { h.Online("mira-phone", false) }, "mira gets g": nil,
			"group ticks": func(h *history) { h.tick("ravi", "all", Delivered, "g") }},
		"a phone gets its own messages back in another order": {"web gets c": func(h *history) {
			h.get("asha-web", 3, "c")
			h.Stored("asha-phone", "c", 3, h.at["c"])
			h.Stored("asha-phone", "b", 4, h.at["b"])
		}},
		"a device that was linked later has no older messages": {"after send g": func(h *history) { h.Link("mira-web", "mira")(); h.Online("mira-web", true) }},
	} {
		t.Run(name, func(t *testing.T) {
			if v := play(steps).Judge(strict); !v.OK() {
				t.Errorf("%v", v.Examples)
			}
		})
	}
}

// Each mistake must be counted under its own name, and under no other.
func TestMistakesAreFound(t *testing.T) {
	type counts struct{ missing, duplicates, order, delivered, read, noTick, back, unauthorized, left int }
	for name, c := range map[string]struct {
		steps map[string]func(h *history)
		want  counts
	}{
		"a confirmed message is lost": {map[string]func(h *history){"ravi gets b": nil},
			counts{missing: 1, delivered: 2, read: 0}},
		"the website misses an own message": {map[string]func(h *history){"web gets b": nil}, counts{missing: 1}},
		"a message has two numbers": {map[string]func(h *history){"after ravi gets b": func(h *history) { h.Stored("ravi-phone", "b", 7, h.at["b"]) }},
			counts{duplicates: 1}},
		"a message is shown twice": {map[string]func(h *history){"after ravi gets b": func(h *history) { h.Shown("ravi-phone", "b") }},
			counts{duplicates: 1}},
		"two answers name two times": {map[string]func(h *history){"after send b": func(h *history) { h.Answered("b", Saved, Position{1, "b"}) }},
			counts{duplicates: 1}},
		"a message overtakes the one before it": {map[string]func(h *history){
			"ravi gets a": func(h *history) { h.get("ravi-phone", 2, "b"); h.get("ravi-phone", 3, "a") }, "ravi gets b": nil},
			counts{order: 1}},
		"a tick comes before the message": {map[string]func(h *history){"ravi gets c": func(h *history) { h.tick("ravi", "", Delivered, "c"); h.get("ravi-phone", 3, "c") }},
			counts{delivered: 2}}, // at both devices of Asha
		"a tick covers an earlier message that is missing": {map[string]func(h *history){"ravi gets a": nil}, counts{missing: 1, delivered: 2}},
		"a read tick covers a message that was not read":   {map[string]func(h *history){"ravi reads": func(h *history) { h.Read("ravi-phone", "a", "c") }}, counts{read: 2}},
		"a tick never comes":                               {map[string]func(h *history){"ravi's tick": nil}, counts{noTick: 6}}, // 3 messages at 2 devices
		"a read tick never comes":                          {map[string]func(h *history){"ravi's read tick": nil}, counts{noTick: 6}},
		"a receipt goes back":                              {map[string]func(h *history){"end": func(h *history) { h.Regressed("ravi's phone: 7 after 9") }}, counts{back: 1}},
		"a stranger gets a message":                        {map[string]func(h *history){"end": func(h *history) { h.Stored("mira-phone", "a", 2, h.at["a"]) }}, counts{unauthorized: 1}},
		"work is left":                                     {map[string]func(h *history){"end": func(h *history) { h.Left("unfinished tasks", 3) }}, counts{left: 3}},
		"somebody who had left gets the message": {map[string]func(h *history){"send g": func(h *history) {
			h.Members("all", "mira", false)()
			h.pass(time.Second)
			h.send("g", "", "", "all")
		}, "group ticks": func(h *history) { h.tick("ravi", "all", Delivered, "g") }}, counts{unauthorized: 1}},
		"a new member's tick covers an older message": {map[string]func(h *history){"after ravi's tick": func(h *history) {
			h.Link("nina-phone", "nina")()
			h.Members("all", "nina", true)()
			h.tick("nina", "all", Delivered, "g")
		}}, counts{delivered: 2}},
		"after a block a tick covers the hidden message": {map[string]func(h *history){
			"send b": func(h *history) {
				h.Block("ravi", "asha", true)()
				h.pass(time.Second)
				h.send("b", "a", "ravi", "")
				h.pass(time.Second)
				h.Block("ravi", "asha", false)()
				h.pass(time.Second)
			}, "ravi gets b": nil, "ravi reads": func(h *history) { h.Read("ravi-phone", "a", "c") }, "ravi's read tick": nil},
			counts{delivered: 2, noTick: 4}},
	} {
		t.Run(name, func(t *testing.T) {
			v := play(c.steps).Judge(strict)
			// Without its message Ravi's later read tick is false too; that is not counted here.
			got := counts{v.ConfirmedMissing, v.LogicalDuplicates, v.OrderingViolations, v.FalseDeliveryTicks, v.FalseReadTicks, v.MissingTicks,
				v.ReceiptRegressions, v.UnauthorizedDeliveries, v.WorkLeft}
			if got != c.want {
				t.Errorf("counts %+v, want %+v\n%v", got, c.want, v.Examples)
			}
			if v.OK() {
				t.Error("it says that all is well")
			}
		})
	}
}

// With a limit behind which it begins, a tick can leave out a hidden message.
func TestATickThatBeginsLater(t *testing.T) {
	h := play(map[string]func(h *history){
		"send b": func(h *history) {
			h.Block("ravi", "asha", true)()
			h.pass(time.Second)
			h.send("b", "a", "ravi", "")
			h.pass(time.Second)
			h.Block("ravi", "asha", false)()
			h.pass(time.Second)
		},
		"ravi gets b": nil,
		"ravi's tick": func(h *history) {
			h.tick("ravi", "", Delivered, "a")
			for _, d := range []string{"asha-phone", "asha-web"} {
				h.Tick(Tick{Device: d, From: "ravi", Kind: Delivered, UpTo: h.at["c"], After: h.at["b"]})
			}
		},
		"ravi reads": nil, "ravi's read tick": nil,
	})
	if v := h.Judge(strict); !v.OK() {
		t.Errorf("%v", v.Examples)
	}
}

// Today's contract: the members of now count, and a tick is a position.
func TestTheMembersOfNow(t *testing.T) {
	today := Rules{Deadline: time.Minute}
	h := play(map[string]func(h *history){"after ravi's tick": func(h *history) {
		h.Link("nina-phone", "nina")()
		h.Members("all", "nina", true)()
		h.tick("nina", "all", Delivered, "g")
	}})
	if v := h.Judge(today); !v.OK() {
		t.Errorf("%v", v.Examples)
	}
	if v := h.Judge(strict); v.FalseDeliveryTicks != 2 {
		t.Errorf("with a frozen audience: %+v", v)
	}
}

// The three rules differ when members change after a message was accepted.
func TestWhoHasToGetAGroupMessage(t *testing.T) {
	removed := func(h *history) { h.Members("all", "mira", false)() }
	joined := func(h *history) {
		h.Link("nina-phone", "nina")()
		h.Online("nina-phone", true)
		h.Members("all", "nina", true)()
	}
	ravisTick := func(h *history) { h.tick("ravi", "all", Delivered, "g") }
	for name, c := range map[string]struct {
		steps                 map[string]func(h *history)
		now, then, thenAndNow string // what is wrong
	}{
		"removed, gets it":       {map[string]func(h *history){"after send g": removed}, "", "", ""},
		"removed, gets nothing":  {map[string]func(h *history){"after send g": removed, "mira gets g": nil, "group ticks": ravisTick}, "", "missing", ""},
		"stays, gets nothing":    {map[string]func(h *history){"mira gets g": nil, "group ticks": ravisTick}, "missing", "missing", "missing"},
		"joins, gets nothing":    {map[string]func(h *history){"after send g": joined}, "", "", ""},
		"joins, gets it as well": {map[string]func(h *history){"after send g": func(h *history) { joined(h); h.get("nina-phone", 1, "g") }}, "", "unauthorized", "unauthorized"},
	} {
		for rule, want := range map[Audience]string{MembersNow: c.now, MembersThen: c.then, MembersThenAndNow: c.thenAndNow} {
			t.Run(fmt.Sprintf("%s/%d", name, rule), func(t *testing.T) {
				v := play(c.steps).Judge(Rules{Audience: rule, Deadline: time.Minute})
				switch {
				case v.OK() && want == "":
				case want == "missing" && v.ConfirmedMissing == 1, want == "unauthorized" && v.UnauthorizedDeliveries == 1:
				default:
					t.Errorf("want %q, got %v", want, v.Examples)
				}
			})
		}
	}
}

func TestRecoveryAndDeadline(t *testing.T) {
	h := play(map[string]func(h *history){"ravi gets c": nil, "ravi's tick": nil, "ravi reads": nil, "ravi's read tick": nil,
		"after mira gets g": func(h *history) { h.Healed(); h.pass(30 * time.Second); h.get("ravi-phone", 3, "c") }})
	if v := h.Judge(strict); v.Recovery < 30*time.Second || v.ConfirmedMissing > 0 {
		t.Error(fmt.Sprint(v.Recovery, v.Examples))
	}
	if v := h.Judge(Rules{Audience: MembersThen, Deadline: time.Hour}); !v.OK() {
		t.Errorf("there was still time: %v", v.Examples)
	}
}

// Ravi links a website while Asha's phone tries to send c again and again. The
// website gets it if it was saved after that.
func TestALinkWhileAMessageIsTried(t *testing.T) {
	for name, c := range map[string]struct {
		saved, skew time.Duration // saved: after the link
		missing     int
	}{
		"saved after the link":               {time.Second, 0, 1},
		"saved before the link":              {-time.Second, 0, 0},
		"the clocks may differ by that much": {time.Second, 2 * time.Second, 0},
	} {
		t.Run(name, func(t *testing.T) {
			h := play(map[string]func(h *history){
				"send c": func(h *history) {
					h.Send(Message{ID: "c", Sender: "asha", Device: "asha-phone", To: "ravi", Prev: "b"})
					h.pass(2 * time.Second)
					h.Answered("c", Unknown, Position{})
					h.Link("ravi-web", "ravi")()
					h.Online("ravi-web", true)
					h.at["c"] = Position{h.clock.Add(c.saved).UnixMilli(), "c"}
					h.pass(2 * time.Second)
					h.Answered("c", Saved, h.at["c"])
				},
				"after ravi gets g": func(h *history) { h.get("ravi-web", 1, "g") },
			})
			if v := h.Judge(Rules{Audience: MembersThen, Deadline: time.Minute, ClockSkew: c.skew}); v.ConfirmedMissing != c.missing || v.OK() != (c.missing == 0) {
				t.Errorf("%d missing, want %d: %v", v.ConfirmedMissing, c.missing, v.Examples)
			}
		})
	}
}

// Ravi never gets b, because he had blocked Asha. A tick can say so. If it leaves
// out more than that, a tick is missing.
func TestATickWithExceptions(t *testing.T) {
	for name, c := range map[string]struct {
		except []string
		noTick int
	}{
		"only the hidden message":            {[]string{"b"}, 0},
		"also one that he has":               {[]string{"b", "c"}, 4}, // two ticks at two devices
		"and he says later that he has it":   {[]string{"b", "c", "later"}, 0},
		"nothing: then the tick is not true": {nil, 0},
	} {
		t.Run(name, func(t *testing.T) {
			tick := func(h *history, k Kind, leaveOut ...string) {
				var except []Span
				for _, id := range leaveOut {
					if at, ok := h.at[id]; ok {
						except = append(except, Span{at.AtMs, at.AtMs})
					}
				}
				for _, d := range []string{"asha-phone", "asha-web"} {
					h.Tick(Tick{Device: d, From: "ravi", Kind: k, UpTo: h.at["c"], Except: except})
				}
			}
			h := play(map[string]func(h *history){
				"send b": func(h *history) {
					h.Block("ravi", "asha", true)()
					h.pass(time.Second)
					h.send("b", "a", "ravi", "")
					h.pass(time.Second)
					h.Block("ravi", "asha", false)()
					h.pass(time.Second)
				},
				"ravi gets b": nil,
				"ravi's tick": func(h *history) { tick(h, Delivered, c.except...) },
				"ravi reads":  func(h *history) { h.Read("ravi-phone", "a", "c") },
				"ravi's read tick": func(h *history) {
					tick(h, Read, c.except...)
					if len(c.except) == 3 {
						tick(h, Delivered, "b") // the app then counts c as read too
					}
				},
			})
			v := h.Judge(strict)
			if c.except == nil {
				if v.FalseDeliveryTicks != 2 || v.FalseReadTicks != 2 {
					t.Errorf("%+v", v)
				}
				return
			}
			if v.MissingTicks != c.noTick || v.FalseDeliveryTicks+v.FalseReadTicks > 0 || v.OK() != (c.noTick == 0) {
				t.Errorf("%d ticks are missing, want %d: %v", v.MissingTicks, c.noTick, v.Examples)
			}
		})
	}
}
