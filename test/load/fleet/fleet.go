// Package fleet decides who is who and who writes to whom. All workers and the
// audit compute the same answers from the same few numbers, so nothing about
// single messages has to be sent around.
package fleet

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
)

// User is the number of a test user, from 0. The first two are the pair that is
// followed through the whole run.
type User int

// Shape is everything that the layout follows from.
type Shape struct {
	Seed   uint64 `json:"seed"`
	Users  int    `json:"users"`   // that are online at the peak
	Pool   int    `json:"pool"`    // that are away: until the end, or in turns
	Pairs  int    `json:"pairs"`   // of users who call each other
	Rooms  int    `json:"rooms"`   // group calls
	Chats  int    `json:"chats"`   // workers for users who only write
	Medias int    `json:"medias"`  // workers for users who also call
	Hot    []int  `json:"hot"`     // sizes of the groups for the skew drill
	Toggle int    `json:"toggles"` // groups and accounts whose members and blocks change
	// Turn is how long somebody who is away comes online, again and again. Only
	// runs with phases have it, see Rota. They also have a layout that spreads the
	// writers better. All other runs stay as they always were: 0.
	Turn time.Duration `json:"turn_ns,omitempty"`
	// Daily is for runs that imitate a day: some people write much and most only
	// little, and everybody has one contact that is dearer than the others.
	Daily bool `json:"daily,omitempty"`
}

const (
	probes     = 2
	smallLive  = 10 // members of a small group that come online
	smallPool  = 1
	bigLive    = 91
	bigPool    = 10
	neighbours = 64 // people write to others near them
	contacts   = 4
)

// ShapeFor makes the shape for a timeline.
func ShapeFor(t plan.Timeline, seed uint64, chats, medias int) Shape {
	peak := t.Peak()
	s := Shape{Seed: seed, Users: peak.Users, Pairs: peak.PairCalls, Rooms: peak.GroupRooms, Chats: chats, Medias: medias}
	if peak.Users >= 50 {
		s.Pool, s.Toggle = max(peak.Users/5, 60), min(max(peak.Users/500, 2), 20)
	}
	if s.Pool = min(s.Pool, 20_000); s.Pool > 0 {
		s.Turn = turnFor(t)
	}
	switch {
	case peak.Users >= 5000:
		s.Hot = []int{501, 1001}
	case peak.Users >= 300:
		s.Hot = []int{101, 201}
	}
	return s
}

// Check finds a shape that cannot work.
func (s Shape) Check() error {
	switch {
	case s.Users < probes:
		return errors.New("fleet: at least two users are needed")
	case s.Chats+s.Medias < 1:
		return errors.New("fleet: no workers")
	case s.Callers() > s.Users:
		return fmt.Errorf("fleet: %d callers of %d users", s.Callers(), s.Users)
	case s.Pool > 0 && s.pooled() < bigPool:
		return errors.New("fleet: too few offline users")
	case s.Accounts() >= 1<<userBits:
		return errors.New("fleet: too many users")
	}
	return nil
}

// Callers are the first users: the pair, and those who hold calls.
func (s Shape) Callers() int {
	if s.Pairs+s.Rooms == 0 {
		return probes
	}
	return probes + 2*s.Pairs + plan.GroupCallPeople*s.Rooms
}

// pooled is how many offline users get messages. The others are only added to
// groups and blocked.
func (s Shape) pooled() int { return s.Pool - s.Toggle }

// Accounts is how many users must exist.
func (s Shape) Accounts() int { return s.Users + s.Pool }

// Workers is how many there are. Those with calls come after the others.
func (s Shape) Workers() int { return s.Chats + s.Medias }

// Owner is the worker that plays a user.
func (s Shape) Owner(u User) int {
	i, n := int(u), s.Chats
	if s.Medias > 0 && i < s.Callers() {
		return s.Chats + i%s.Medias
	}
	if n == 0 { // every worker has both kinds
		n = s.Medias
	}
	if s.Turn > 0 {
		// The writers are every second or every fifth user. In a fixed order, some of
		// 15 workers would have all of them.
		return (i%n + int(mix(s.Seed, uint64(i/n))%uint64(n))) % n
	}
	return i % n
}

// Offline reports whether a user belongs to those who are away.
func (s Shape) Offline(u User) bool { return int(u) >= s.Users }

// PairCall returns the two people of a call slot. Slot -1 is the first pair.
func (s Shape) PairCall(slot int) (caller, callee User) {
	return User(probes + 2*slot), User(probes + 2*slot + 1)
}

// Video reports whether a slot has video. One in five has.
func Video(slot int) bool { return slot%5 == 1 }

// Relayed reports whether a slot goes through the TURN server. One in five
// does, of the calls with video and of those without.
func Relayed(slot int) bool { return (slot+slot/5)%5 == 2 }

// RoomVideo reports whether a group call has video. One in five has, and the
// first one, so that a small run has both.
func RoomVideo(room int) bool { return room%5 == 0 }

// Cohort is a kind of calls. Each is judged for itself: if all calls through
// the TURN server fail, 80% good calls must not hide it.
type Cohort string

// The cohorts.
const (
	DirectAudio Cohort = "direct_audio"
	DirectVideo Cohort = "direct_video"
	RelayAudio  Cohort = "turn_audio"
	RelayVideo  Cohort = "turn_video"
	GroupAudio  Cohort = "group_audio"
	GroupVideo  Cohort = "group_video"
	PairAudio   Cohort = "pair_audio" // the first two users
	PairVideo   Cohort = "pair_video"
)

// AllCohorts lists them.
var AllCohorts = []Cohort{DirectAudio, DirectVideo, RelayAudio, RelayVideo, GroupAudio, GroupVideo, PairAudio, PairVideo}

// CohortOf is the kind of the calls of a slot, if there is a relay and video.
func CohortOf(slot int, relay, video bool) Cohort {
	relay, video = relay && Relayed(slot), video && Video(slot)
	switch {
	case relay && video:
		return RelayVideo
	case relay:
		return RelayAudio
	case video:
		return DirectVideo
	default:
		return DirectAudio
	}
}

// RoomCohort is the kind of a group call.
func RoomCohort(room int, video bool) Cohort {
	if video && RoomVideo(room) {
		return GroupVideo
	}
	return GroupAudio
}

// Cohorts says how many calls of each kind there are with so many slots and
// rooms. Group calls count each person.
func Cohorts(pairs, rooms int, relay, video bool) map[Cohort]int {
	n := map[Cohort]int{}
	for slot := range pairs {
		n[CohortOf(slot, relay, video)]++
	}
	for room := range rooms {
		n[RoomCohort(room, video)] += plan.GroupCallPeople
	}
	return n
}

// Kinds of groups.
const (
	SmallGroup  = "small"  // 11 people
	BigGroup    = "big"    // 101 people
	HotGroup    = "hot"    // for the skew drill
	RoomGroup   = "room"   // for a group call
	ToggleGroup = "toggle" // its members change
)

// Group is the number of a group, from 0.
type Group int

type span struct {
	kind  string
	count int
}

func (s Shape) groups() []span {
	if s.Pool == 0 {
		return []span{{RoomGroup, s.Rooms}}
	}
	return []span{{SmallGroup, s.Users / smallLive}, {BigGroup, s.Users / bigLive}, {HotGroup, len(s.Hot)}, {RoomGroup, s.Rooms}, {ToggleGroup, s.Toggle}}
}

// Groups is how many groups must exist.
func (s Shape) Groups() (n int) {
	for _, g := range s.groups() {
		n += g.count
	}
	return n
}

// Find returns the kind of a group and its number among those.
func (s Shape) Find(g Group) (kind string, i int) {
	i = int(g)
	for _, k := range s.groups() {
		if i < k.count {
			return k.kind, i
		}
		i -= k.count
	}
	return "", 0
}

// GroupOf is the opposite of Find.
func (s Shape) GroupOf(kind string, i int) Group {
	for _, k := range s.groups() {
		if k.kind == kind {
			return Group(i)
		}
		i += k.count
	}
	return -1
}

func (s Shape) poolUser(i int) User { return User(s.Users + i%s.pooled()) }

// live is the part of a group that comes online: a row of users.
func (s Shape) live(kind string, i int) (first, count int) {
	switch kind {
	case SmallGroup:
		return i * smallLive, smallLive
	case BigGroup:
		return i * bigLive, bigLive
	case HotGroup:
		live := s.Hot[i] * 9 / 10
		return s.Users / 5, live
	case RoomGroup:
		return probes + 2*s.Pairs + i*plan.GroupCallPeople, plan.GroupCallPeople
	default: // ToggleGroup
		if s.Turn > 0 && s.Callers()+2*s.Toggle <= s.Users {
			return s.Callers() + 2*i, 2 // online also when the crowd stays small
		}
		return s.Users/10 + 2*i, 2
	}
}

// absent is the part of a group that is away: a row of people of the pool.
func (s Shape) absent(kind string, i, live int) (first, count int) {
	switch kind {
	case SmallGroup:
		return i, smallPool
	case BigGroup:
		return i * bigPool, bigPool
	case HotGroup:
		return 0, min(s.Hot[i]-live, s.pooled())
	default:
		return 0, 0
	}
}

// Members lists a group. The first one makes it and is its admin.
func (s Shape) Members(g Group) []User {
	kind, i := s.Find(g)
	first, count := s.live(kind, i)
	members := make([]User, 0, count+bigPool)
	for u := first; u < first+count; u++ {
		members = append(members, User(u))
	}
	from, offline := s.absent(kind, i, count)
	for j := range offline {
		members = append(members, s.poolUser(from+j))
	}
	return members
}

// Fixture is the account that a toggle group adds and removes, and that its
// admin blocks and unblocks. Nobody writes to it.
func (s Shape) Fixture(i int) User { return User(s.Users + s.pooled() + i) }

// Message says who writes a planned message, and where.
type Message struct {
	From  User
	To    User  // for a direct chat
	Group Group // -1 for a direct chat
	Bytes int
}

// mix is splitmix64: a number that looks random but is always the same.
func mix(parts ...uint64) uint64 {
	var h uint64 = 0x9e3779b97f4a7c15
	for _, p := range parts {
		h += p + 0x9e3779b97f4a7c15
		h = (h ^ h>>30) * 0xbf58476d1ce4e5b9
		h = (h ^ h>>27) * 0x94d049bb133111eb
		h ^= h >> 31
	}
	return h
}

func (s Shape) roll(n uint64, what uint64) float64 {
	return float64(mix(s.Seed, n, what)>>11) / (1 << 53)
}

const golden = 0.6180339887498949

const (
	rollKind uint64 = iota + 1
	rollOffline
	rollTo
	rollBytes
	rollHot
	rollHotSender
)

// Skew is what the skew drill does at a moment.
type Skew int

// The five parts of the drill, in this order.
const (
	NoSkew     Skew = iota
	TenPercent      // a tenth of the messages comes from 1% of the users
	Quarter         // a quarter does
	OnePerson       // a fifth of the messages goes to one person
	BusyGroup       // one group of 101 gets many messages
	HugeGroups      // 1% of the messages goes to the biggest groups
)

// SkewAt returns the part of the drill, for the share of its time that is over.
func SkewAt(done float64) Skew { return Skew(min(max(int(done*5), 0), 4) + 1) }

// Next says who writes message number n, when users and senders are as many as
// given and so many messages are written in a second (0: not known). It never
// picks the first two users: they follow their own clock. It is false if there is
// nobody.
func (s Shape) Next(n uint64, users, senders int, rate float64, skew Skew) (Message, bool) {
	online := users - probes
	if online < 2 {
		return Message{}, false
	}
	senders = min(max(senders, 1), online)
	// Steps of the golden ratio visit all senders evenly, also while their
	// number changes. So nobody comes near the limit for one user.
	_, f := math.Modf(float64(n%(1<<40)) * golden)
	rank := int(f * float64(senders))
	m := Message{From: User(probes + rank*online/senders), Group: -1, Bytes: size(s.roll(n, rollBytes))}
	if s.Daily {
		m.From = s.writer(n, online, senders, rate)
	}

	switch hot := s.roll(n, rollHot); {
	case skew == TenPercent && hot < 0.10, skew == Quarter && hot < 0.25:
		m.From = User(probes + int(s.roll(n, rollHotSender)*float64(max(online/100, 1)))*min(100, online)%online)
	case skew == OnePerson && hot < 0.20:
		if m.To = User(users / 3); m.To >= probes && m.From != m.To {
			return m, true
		}
	case skew == BusyGroup && hot < 0.02:
		if s.sendToGroup(&m, n, BigGroup, users/bigLive/2, users) {
			return m, true
		}
	case skew == HugeGroups && hot < 0.01:
		if s.sendToGroup(&m, n, HotGroup, int(n%uint64(max(len(s.Hot), 1))), users) {
			return m, true
		}
	}

	kind := s.roll(n, rollKind)
	switch {
	case s.Pool == 0 || users < 50:
	case s.Daily:
		if into := s.groupKind(m.From, kind, users); into == BigGroup && s.fromGroup(&m, BigGroup, bigLive, users) || into == SmallGroup && s.fromGroup(&m, SmallGroup, smallLive, users) {
			return m, true
		}
	case users < 500 && kind < 0.5, users >= 500 && kind >= 0.8 && kind < 0.98:
		if s.fromGroup(&m, SmallGroup, smallLive, users) {
			return m, true
		}
	case users >= 500 && kind >= 0.98:
		if s.fromGroup(&m, BigGroup, bigLive, users) {
			return m, true
		}
	}
	if s.Pool > 0 && users >= 50 && s.roll(n, rollOffline) < 0.10 {
		m.To = s.poolUser(int(mix(s.Seed, uint64(m.From), n%contacts) % uint64(s.pooled())))
		return m, true
	}
	which := s.roll(n, rollTo)
	if s.Daily {
		m.To = s.contact(m.From, favourite(which), users)
	} else {
		m.To = s.contact(m.From, int(which*contacts), users)
	}
	return m, true
}

// fromGroup sends to the group that the sender is in, if all its members who
// come online are there.
func (s Shape) fromGroup(m *Message, kind string, live, users int) bool {
	i := int(m.From) / live
	if (i+1)*live > users || i >= s.Users/live {
		return false
	}
	m.Group = s.GroupOf(kind, i)
	return true
}

// sendToGroup picks a sender out of a given group.
func (s Shape) sendToGroup(m *Message, n uint64, kind string, i, users int) bool {
	if kind == HotGroup && i >= len(s.Hot) {
		return false
	}
	first, count := s.live(kind, i)
	if first < probes || first+count > users {
		return false
	}
	m.From = User(first + int(s.roll(n, rollHotSender)*float64(count)))
	m.Group = s.GroupOf(kind, i)
	return true
}

// contact is one of the few people that a user writes to.
func (s Shape) contact(u User, which, users int) User {
	base := probes + (int(u)-probes)/neighbours*neighbours
	n := min(neighbours, users-base)
	if n < 2 { // alone at the end of the row
		return User(base - 1 - int(mix(s.Seed, uint64(u), uint64(which))%uint64(max(min(base-probes, neighbours), 1))))
	}
	step := 1 + int(mix(s.Seed, uint64(u), uint64(which))%uint64(n-1))
	return User(base + (int(u)-base+step)%n)
}

func size(roll float64) int {
	switch {
	case roll < 0.70:
		return 128
	case roll < 0.95:
		return 512
	default:
		return 2048
	}
}

// Recipients are the people who must get a message: independent of what any
// worker has seen.
func (s Shape) Recipients(m Message) []User {
	if m.Group < 0 {
		return []User{m.To}
	}
	return slices.DeleteFunc(s.Members(m.Group), func(u User) bool { return u == m.From })
}
