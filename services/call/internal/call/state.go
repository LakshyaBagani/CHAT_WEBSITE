package call

import (
	"slices"
	"strings"
	"time"
)

// Kind is the kind of a call. It is stored, and is a label of metrics.
type Kind string

const (
	Direct Kind = "direct"
	Group  Kind = "group"
)

// State is where a call stands. It only moves forward.
type State string

const (
	Ringing State = "ringing"
	Running State = "active"
	// Ending means that somebody must still be told, or a missed call written.
	Ending State = "ending"
	Over   State = "ended"
)

// Reason says why a call stopped.
type Reason string

const (
	Declined  Reason = "declined"
	Busy      Reason = "busy"
	NoAnswer  Reason = "no_answer"
	Cancelled Reason = "cancelled"
	Finished  Reason = "ended"
	// Elsewhere is only told to devices; the call itself goes on.
	Elsewhere Reason = "answered_elsewhere"
)

// PersonState is where one person of a group call stands.
type PersonState string

const (
	Rung     PersonState = "ringing"
	Unnoted  PersonState = "missed" // the missed call is still to be written
	Refused  PersonState = "declined"
	Answered PersonState = "answered" // has a token, not seen in the room yet
	Inside   PersonState = "in"
	Outside  PersonState = "out"
)

// Person is somebody in a group call.
type Person struct {
	State  PersonState
	Device DeviceID // the one that answered last
	// The newest visit to the room that is known. It stays after the person
	// left, so that a late event about it changes nothing.
	Session string
	Joined  time.Time
}

const (
	// keepFor is how long a call is remembered.
	keepFor = 12 * time.Hour
	// retryAfter is how long one server has to finish a call before another
	// one tries it again.
	retryAfter = 10 * time.Second
	// checkEvery is how often the room of a group call is looked at.
	checkEvery = time.Minute
	// settled is how old a visit must be before its absence in a list counts.
	settled = 15 * time.Second
)

// Call is one call. Its methods change only the value; the Store saves it.
type Call struct {
	ID      ID
	Kind    Kind
	Group   GroupID // group calls
	Caller  Device
	Callee  Device // direct calls; the device is set by the answer
	Video   bool
	Blocked bool // the callee blocked the caller: nobody is rung

	State     State
	Reason    Reason
	StartedAt time.Time
	RingUntil time.Time // zero when nobody is rung
	LookAt    time.Time // zero: no timer
	RoomLost  bool      // the last check found no room
	People    map[UserID]Person

	Revision int64 // for the Store
}

// Expires is when the call is forgotten.
func (c *Call) Expires() time.Time { return c.StartedAt.Add(keepFor) }

// IsOver reports whether nobody can take part any more.
func (c *Call) IsOver() bool { return c.State == Ending || c.State == Over }

func newDirect(id ID, caller Device, callee UserID, video, blocked bool, now time.Time, ringFor time.Duration) Call {
	return Call{ID: id, Kind: Direct, Caller: caller, Callee: Device{User: callee}, Video: video, Blocked: blocked,
		State: Ringing, StartedAt: now, RingUntil: now.Add(ringFor), LookAt: now.Add(ringFor)}
}

// newGroup makes a call that rings the given people, or nobody if rung is nil.
func newGroup(id ID, caller Device, g GroupID, video bool, rung []UserID, now time.Time, ringFor time.Duration) Call {
	c := Call{ID: id, Kind: Group, Group: g, Caller: caller, Video: video, State: Running, StartedAt: now,
		LookAt: now.Add(checkEvery), People: map[UserID]Person{caller.User: {State: Answered, Device: caller.ID}}}
	if rung != nil {
		c.State, c.RingUntil, c.LookAt = Ringing, now.Add(ringFor), now.Add(ringFor)
		for _, u := range rung {
			c.People[u] = Person{State: Rung}
		}
	}
	return c
}

// ringing returns the people whose devices ring.
func (c *Call) ringing() []UserID {
	if c.Kind == Direct {
		if c.State == Ringing && !c.Blocked {
			return []UserID{c.Callee.User}
		}
		return nil
	}
	return c.peopleIn(Rung)
}

// missed returns the people who get a missed call, once the call is ending or
// the time to answer is over. Whoever declined has seen the call; a busy phone
// declines by itself.
func (c *Call) missed() []UserID {
	if c.Kind == Direct {
		if !c.Blocked && (c.Reason == NoAnswer || c.Reason == Cancelled || c.Reason == Busy) {
			return []UserID{c.Callee.User}
		}
		return nil
	}
	return c.peopleIn(Unnoted)
}

// peopleIn returns the people of a group call in one of the states, in order.
func (c *Call) peopleIn(states ...PersonState) []UserID {
	var us []UserID
	for u, p := range c.People {
		if slices.Contains(states, p.State) {
			us = append(us, u)
		}
	}
	slices.SortFunc(us, func(a, b UserID) int { return strings.Compare(a.String(), b.String()) })
	return us
}

// answer lets a device take a direct call. The first one wins, and gets the
// same answer again if it repeats the request.
func (c *Call) answer(who Device) Result {
	switch {
	case c.IsOver():
		return Ended
	case c.State == Ringing:
		c.State, c.Callee.ID, c.LookAt = Running, who.ID, time.Time{}
		return OK
	case c.Callee.ID == who.ID:
		return OK
	}
	return AnsweredElsewhere
}

// enter lets a device into a group call. With replace it may take the place of
// another device of the same user.
func (c *Call) enter(who Device, replace bool, maxPeople int) Result {
	p := c.People[who.User]
	present := p.State == Answered || p.State == Inside
	switch {
	case c.IsOver():
		return Ended
	case present && p.Device != who.ID && !replace:
		return AnsweredElsewhere
	case !present && len(c.peopleIn(Inside)) >= maxPeople:
		return Full
	}
	if p.State != Inside {
		p.State = Answered
	}
	p.Device = who.ID
	c.setPerson(who.User, p)
	c.answeredBy(who.User)
	c.RoomLost = false
	return OK
}

func (c *Call) setPerson(u UserID, p Person) {
	if c.People == nil {
		c.People = map[UserID]Person{}
	}
	c.People[u] = p
}

// answeredBy starts a group call with the first person who joins the caller.
func (c *Call) answeredBy(u UserID) {
	if c.State == Ringing && u != c.Caller.User {
		c.State = Running // the timer stays, for those who still ring
	}
}

// joined notes that a visit to the room began. Visits are ordered by their
// start, so repeated, late and swapped events change nothing.
func (c *Call) joined(v Participant) {
	p := c.People[v.User]
	if v.Session == p.Session || v.Joined.Before(p.Joined) {
		return
	}
	p.State, p.Session, p.Joined = Inside, v.Session, v.Joined
	c.setPerson(v.User, p)
	c.answeredBy(v.User)
	c.RoomLost = false
}

// left notes that a visit ended. The end of an older visit does not count: a
// second device has replaced the first one.
func (c *Call) left(v Participant) {
	p := c.People[v.User]
	switch {
	case v.Session == p.Session:
		if p.State != Inside {
			return // out before, or on the way back with a new token
		}
	case !v.Joined.After(p.Joined):
		return
	}
	p.State, p.Session, p.Joined = Outside, v.Session, v.Joined
	c.setPerson(v.User, p)
}

// hangUp takes a device out of a group call. It reports whether the device was
// the one in the call.
func (c *Call) hangUp(who Device) bool {
	p := c.People[who.User]
	if p.Device != who.ID || p.State != Answered && p.State != Inside {
		return false
	}
	p.State = Outside
	c.setPerson(who.User, p)
	return true
}

// refuse stops the ringing for one person of a group call.
func (c *Call) refuse(u UserID, r Reason) {
	p := c.People[u]
	if p.State != Rung {
		return
	}
	p.State = Refused
	if r == Busy {
		p.State = Unnoted
	}
	c.setPerson(u, p)
}

// stop ends the call. A direct call that was answered is over at once. For all
// others something is left to do, and the timer makes sure that it is done.
func (c *Call) stop(r Reason, now time.Time) {
	if c.IsOver() {
		return
	}
	c.Reason = r
	if c.Kind == Direct && c.State == Running {
		c.State, c.LookAt = Over, time.Time{}
		return
	}
	c.State, c.LookAt = Ending, now.Add(retryAfter)
	c.giveUpRinging()
}

func (c *Call) giveUpRinging() {
	for _, u := range c.peopleIn(Rung) {
		c.setPerson(u, Person{State: Unnoted})
	}
}

// job is what a due timer asks for.
type job int

const (
	noJob     job = iota
	endCall       // tell everybody and write missed calls
	endRing       // the same for those who did not join; the call goes on
	checkRoom     // see if the room still exists
)

// due looks at the timer, and moves it so that no other server does the same.
func (c *Call) due(now time.Time) job {
	if c.LookAt.IsZero() || c.LookAt.After(now) {
		return noJob
	}
	c.LookAt = now.Add(retryAfter)
	switch c.State {
	case Ringing:
		c.stop(NoAnswer, now)
		return endCall
	case Ending:
		return endCall
	case Running:
		if !now.Before(c.RingUntil) {
			c.giveUpRinging()
		}
		if len(c.missed()) > 0 {
			return endRing
		}
		c.LookAt = now.Add(checkEvery)
		return checkRoom
	}
	c.LookAt = time.Time{}
	return noJob
}

// noted is called when the missed calls of these people are written.
func (c *Call) noted(us []UserID, now time.Time) {
	for _, u := range us {
		if c.People[u].State == Unnoted {
			delete(c.People, u)
		}
	}
	switch c.State {
	case Ending:
		c.State, c.LookAt = Over, time.Time{}
	case Running:
		if c.Kind == Group {
			c.LookAt = now.Add(checkEvery)
		}
	}
}

// compare takes over what the media server says about its room. It repairs
// what lost events left behind. asOf is a time before the list was made.
func (c *Call) compare(people []Participant, asOf time.Time) {
	present := map[UserID]string{}
	for _, v := range people {
		present[v.User] = v.Session
		c.joined(v)
	}
	for _, u := range c.peopleIn(Inside) {
		if p := c.People[u]; present[u] != p.Session && p.Joined.Before(asOf.Add(-settled)) {
			c.left(Participant{User: u, Session: p.Session, Joined: p.Joined})
		}
	}
}
