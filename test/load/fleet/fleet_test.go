package fleet

import (
	"fmt"
	"math"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
)

func shape(t *testing.T, profile string) (Shape, plan.Timeline) {
	t.Helper()
	o := plan.Options{}
	if profile == plan.P0 {
		o.Steps = filepath.Join("..", "plan", "testdata", "p0.json")
	}
	line, err := plan.New(profile, o)
	if err != nil {
		t.Fatal(err)
	}
	s := ShapeFor(line, 4101, 6, 3)
	if err := s.Check(); err != nil {
		t.Fatal(err)
	}
	return s, line
}

func TestIDs(t *testing.T) {
	for _, away := range []bool{false, true} {
		id := ID{Run: 0xabc, From: 469_999, Seq: MaxSeq, At: time.UnixMilli(1_798_000_000_123), Away: away}
		text := id.String()
		if u := uuid.MustParse(text); u.Version() != 7 || u.Variant() != uuid.RFC4122 {
			t.Errorf("%s is not a UUIDv7", text)
		}
		if back, ok := ParseID(text); !ok || back != id {
			t.Errorf("read %+v from %+v", back, id)
		}
	}
	if _, ok := ParseID(uuid.Must(uuid.NewV7()).String()); ok {
		t.Error("a foreign id was accepted")
	}
}

// At the peak the traffic must have the promised mix.
func TestMix(t *testing.T) {
	s, _ := shape(t, plan.Core)
	const messages = 400_000
	kinds, perSender := map[string]int{}, map[User]int{}
	var copies, offline int
	for n := range uint64(messages) {
		m, ok := s.Next(n, 100_000, 50_000, 0, NoSkew)
		if !ok {
			t.Fatal("no message")
		}
		kind := "direct"
		if m.Group >= 0 {
			kind, _ = s.Find(m.Group)
		}
		kinds[kind]++
		perSender[m.From]++
		to := s.Recipients(m)
		copies += len(to)
		for _, u := range to {
			if u == m.From || int(u) >= s.Accounts() || int(m.From) < probes {
				t.Fatalf("message %d: %+v goes to %d", n, m, u)
			}
			if s.Offline(u) {
				offline++
			}
		}
		if m.Group >= 0 && !slices.Contains(s.Members(m.Group), m.From) {
			t.Fatalf("%d is not in group %d", m.From, m.Group)
		}
	}
	near := func(what string, got, want, within float64) {
		if math.Abs(got-want) > within {
			t.Errorf("%s: %.3f, want %.3f", what, got, want)
		}
	}
	near("direct", float64(kinds["direct"])/messages, 0.80, 0.005)
	near("small groups", float64(kinds[SmallGroup])/messages, 0.18, 0.005)
	near("big groups", float64(kinds[BigGroup])/messages, 0.02, 0.002)
	near("copies of a message", float64(copies)/messages, 4.6, 0.15)
	near("offline", float64(offline)/float64(copies), 0.10, 0.01)
	if len(perSender) < 49_900 {
		t.Errorf("only %d of 50,000 senders write", len(perSender))
	}
	for u, n := range perSender {
		if n > 10 { // 8 is the average
			t.Fatalf("user %d writes %d messages", u, n)
		}
	}
}

// Nobody may come near 60 messages in any minute, in any stage.
func TestNobodyIsOverTheLimit(t *testing.T) {
	for _, profile := range []string{plan.Pilot, plan.Small} {
		s, line := shape(t, profile)
		before := line[0].Level
		var planned float64
		for _, stage := range line {
			counts := map[User]int{}
			window := min(time.Minute, stage.Length())
			from, to := stage.Sent(before, stage.Length()-window), stage.Sent(before, stage.Length())
			for n := math.Ceil(from); n < to; n++ {
				at, _ := stage.When(before, n)
				l := stage.At(before, at)
				skew := NoSkew
				if stage.Drill == plan.Skew {
					skew = SkewAt(float64(at) / float64(stage.Length()))
				}
				if m, ok := s.Next(uint64(planned+n), l.Users, l.Senders, 0, skew); ok {
					if int(m.From) >= l.Users {
						t.Fatalf("%s: user %d writes, but only %d are online", stage.Name, m.From, l.Users)
					}
					counts[m.From]++
				}
			}
			for u, n := range counts {
				if n > 45 {
					t.Errorf("%s, stage %s: user %d writes %d messages in a minute", profile, stage.Name, u, n)
				}
			}
			planned += to
			before = stage.Level
		}
	}
}

func TestSkew(t *testing.T) {
	for _, profile := range []string{plan.Core, plan.Climb} {
		t.Run(profile, func(t *testing.T) { skewed(t, profile) })
	}
}

// skewed looks at the drill, for which half or a third of the users are online.
func skewed(t *testing.T, profile string) {
	const online = 50_000
	s, _ := shape(t, profile)
	count := func(skew Skew) (top float64, to map[string]int) {
		from := map[User]int{}
		to = map[string]int{}
		for n := range uint64(100_000) {
			m, _ := s.Next(n, online, 10_000, 0, skew)
			from[m.From]++
			to[fmt.Sprint(m.To, m.Group)]++
		}
		counts := slices.Sorted(func(yield func(int) bool) {
			for _, n := range from {
				if !yield(-n) {
					return
				}
			}
		})
		sum := 0
		for _, n := range counts[:500] {
			sum -= n
		}
		return float64(sum) / 100_000, to
	}
	if top, _ := count(TenPercent); top < 0.095 || top > 0.18 {
		t.Errorf("1%% of the users write %.2f of the messages, want a tenth", top)
	}
	if top, _ := count(Quarter); top < 0.24 || top > 0.33 {
		t.Errorf("1%% of the users write %.2f of the messages, want a quarter", top)
	}
	if _, to := count(OnePerson); to[fmt.Sprint(User(online/3), Group(-1))] < 19_000 {
		t.Error("the popular user gets too little")
	}
	if _, to := count(HugeGroups); to[fmt.Sprint(User(0), s.GroupOf(HotGroup, 0))] < 400 || to[fmt.Sprint(User(0), s.GroupOf(HotGroup, 1))] < 400 {
		t.Error("the huge groups get too little")
	}
}

func TestLayout(t *testing.T) {
	for _, profile := range plan.Profiles {
		s, _ := shape(t, profile)
		owners := map[int]int{}
		for u := range s.Accounts() {
			o := s.Owner(User(u))
			if o < 0 || o >= s.Workers() {
				t.Fatalf("user %d belongs to worker %d", u, o)
			}
			owners[o]++
		}
		for slot := range s.Pairs {
			a, b := s.PairCall(slot)
			if s.Owner(a) == s.Owner(b) || s.Owner(a) < s.Chats {
				t.Fatalf("%s: slot %d is on workers %d and %d", profile, slot, s.Owner(a), s.Owner(b))
			}
		}
		for g := range s.Groups() {
			kind, i := s.Find(Group(g))
			if s.GroupOf(kind, i) != Group(g) {
				t.Fatalf("group %d is not found again", g)
			}
			members := s.Members(Group(g))
			slices.Sort(members)
			if len(slices.Compact(slices.Clone(members))) != len(members) || members[0] < 0 || int(members[len(members)-1]) >= s.Accounts() {
				t.Fatalf("%s: group %d (%s) has wrong members", profile, g, kind)
			}
		}
	}
}

func TestCallMix(t *testing.T) {
	counts := map[[2]bool]int{}
	for slot := range 1000 {
		counts[[2]bool{Video(slot), Relayed(slot)}]++
	}
	if counts[[2]bool{false, false}] != 640 || counts[[2]bool{false, true}] != 160 || counts[[2]bool{true, false}] != 160 || counts[[2]bool{true, true}] != 40 {
		t.Errorf("the mix of 1,000 calls is %v", counts)
	}
	if Video(0) || !Video(1) || Video(2) {
		t.Error("three calls are not two with audio and one with video")
	}
}
