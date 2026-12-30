package actor

import (
	"context"
	"maps"
	"slices"
	"time"

	"google.golang.org/protobuf/proto"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
)

// This file is what the actor of a member does with Limits.Shared: messages of groups
// are not in the user's log, but in those of the groups. A worker offers each one as soon
// as the group has it. The rules are in userlog/groups.go.

const (
	groupReads = 4 // pages of groups that one user reads at the same time
	fillerWait = time.Second
	// joinMargin: a row that was written so long before somebody joined is not for him,
	// whatever the clocks say.
	joinMargin = time.Minute
)

// Offer says that the log of a group has a message for the user. It is answered when it
// is certain that he will get it, by this master or by the next one.
type Offer struct {
	Entry *chatv1.LogEntry // of the group's log
	Place *chatv1.LogPlace // where it has the entry
	Trace map[string]string
}

func (o Offer) group() string { return o.Entry.GetMessage().GetChat().GetId() }

func (o Offer) plan(a *Actor, b *userlog.Batch) (any, error) {
	return nil, a.state.PlanOffer(b, o.group())
}

// saved runs after the hint was written and ZooKeeper has said that this server is still
// the master. If the state is gone, the next load finds the hint and reads the groups.
func (o Offer) saved(a *Actor) {
	if a.state != nil {
		a.state.OfferGroup(o.group(), o.Entry, o.Place, o.Trace, time.Now())
	}
}
func (o Offer) size() int { return proto.Size(o.Entry) }

// filler saves an entry that says nothing, so that messages of groups can get seqs.
type filler struct{ noEffect }

func (filler) plan(a *Actor, b *userlog.Batch) (any, error) { a.state.PlanFiller(b); return nil, nil }
func (filler) saved(a *Actor)                               { a.groups.fillAt = time.Time{} }

// noteGroupsGone saves that messages of groups have expired before a device had them.
type noteGroupsGone struct{ noEffect }

func (noteGroupsGone) plan(a *Actor, b *userlog.Batch) (any, error) {
	a.state.PlanGroupsGone(b)
	return nil, nil
}

var _ = []Op{Offer{}, filler{}, noteGroupsGone{}}

// groups is what an actor does for the groups of its user.
type groups struct {
	opening map[string][]*job // offers of groups without a line; a helper looks for the start
	held    int               // jobs in opening
	reading map[string]bool
	failed  map[string]failure // reads that must wait
	gone    failure            // of noteGroupsGone
	fillAt  time.Time          // no other filler before
	next    time.Time          // when startGroups has to run again
}

type failure struct {
	at   time.Time // not before
	wait time.Duration
}

func (f failure) again() failure {
	next, wait := longer(f.wait)
	return failure{at: time.Now().Add(wait), wait: next}
}

func (g *groups) quiet() bool { return g.held == 0 && len(g.reading) == 0 }

func (a *Actor) shared() bool { return a.registry.config.Limits.Shared }

// openLines keeps back the offers of groups that the user has no line for, and finds out
// where these begin.
func (a *Actor) openLines(round []*job) (ready []*job) {
	if !a.shared() {
		return round
	}
	g := &a.groups
	for _, j := range round {
		o, ok := j.op.(Offer)
		if !ok || a.state.Deleted || a.state.HasGroup(o.group()) {
			ready = append(ready, j)
			continue
		}
		if g.opening == nil {
			g.opening = map[string][]*job{}
		}
		first := g.opening[o.group()] == nil
		g.opening[o.group()] = append(g.opening[o.group()], j)
		if g.held++; first {
			a.findStart(o.group(), o.Place.GetSeq())
		}
	}
	return ready
}

func (a *Actor) findStart(group string, seq int64) {
	a.help(func(ctx context.Context) func() {
		start, err := a.startOf(ctx, group, seq)
		return func() {
			jobs := a.groups.opening[group]
			delete(a.groups.opening, group)
			a.groups.held -= len(jobs)
			if err != nil {
				a.failAll(jobs, ErrUnavailable)
				a.log.Warn("cannot find out what a member can read", "group_id", group, "err", err)
				return
			}
			if a.state != nil {
				a.state.StartGroup(group, start)
			}
			a.journal.queue = append(jobs, a.journal.queue...)
		}
	})
}

// startOf returns the last seq of a group that is certainly not for the user. seq is that
// of a message that he should get. It runs in a helper.
func (a *Actor) startOf(ctx context.Context, group string, seq int64) (int64, error) {
	deps := a.registry.deps.Groups
	stays, err := deps.Stays.Stays(ctx, group, a.user, 0, 0)
	if err != nil {
		return 0, err
	}
	if len(stays) == 0 {
		return seq, nil // he left so long ago that the message has expired
	}
	joined := slices.MinFunc(stays, func(a, b userlog.Stay) int { return int(min(max(a.JoinedMs-b.JoinedMs, -1), 1)) }).JoinedMs
	limit := time.UnixMilli(joined).Add(-joinMargin)
	lowest := seq
	for before := int64(0); ; before = lowest {
		rows, err := deps.Rows.MessagesBefore(ctx, group, before, readPage)
		if err != nil {
			return 0, err
		}
		for _, r := range rows {
			if r.WrittenAt.Before(limit) {
				return min(r.Entry.Seq, seq-1), nil
			}
			lowest = min(lowest, r.Entry.Seq)
		}
		if len(rows) < readPage {
			return lowest - 1, nil
		}
	}
}

// startGroups does everything that is due for the user's groups. The state can be gone
// afterwards.
func (a *Actor) startGroups(now time.Time) {
	g := &a.groups
	g.next = time.Time{}
	if !a.shared() || a.state.Deleted {
		return
	}
	if a.noteGone(now); a.state == nil {
		return
	}
	if a.giveGroups(now); a.state == nil {
		return
	}
	a.state.MakeGroupTicks(now)
	if a.state.GroupStopsOver() {
		a.flushSoon()
	}
	attached := make(map[userlog.DeviceID]bool, len(a.routes)) // true: it can take something
	for device, r := range a.routes {
		attached[device] = a.groupRoom(r) > 0
	}
	a.readGroups(attached, now)
	a.state.RestGroups(attached)
}

func (a *Actor) noteGone(now time.Time) {
	g := &a.groups
	if !a.state.GroupsGone() {
		g.gone = failure{}
		return
	}
	if !now.Before(g.gone.at) {
		a.save([]*job{{op: noteGroupsGone{}}}, false, false)
		if a.state == nil || !a.state.GroupsGone() {
			return
		}
		g.gone = g.gone.again()
	}
	g.next = earliest(g.next, g.gone.at)
}

// groupRoom is how many messages of groups a device can get now.
func (a *Actor) groupRoom(r *route) int {
	if r.pushing || r.sent < a.state.Settled() { // the rest of its log comes first
		return 0
	}
	return min(pushEntries, maxUnconfirmed-len(r.unconfirmed))
}

// giveGroups sends messages of groups to the devices that have everything else.
func (a *Actor) giveGroups(now time.Time) {
	busy := a.saving != nil && a.saving.opens()
	unready := false
	for device, r := range a.routes {
		room := a.groupRoom(r)
		if room <= 0 || !a.state.GroupsWait(device) {
			continue
		}
		if busy || !a.state.GroupsReady() {
			unready = true
			continue
		}
		list := a.state.GiveGroups(device, room, pushBytes, now)
		if len(list) == 0 {
			continue
		}
		upTo := list[len(list)-1].Seq
		r.pushing = true
		a.givenTo[device] = max(a.givenTo[device], upTo)
		to := r.Route
		a.help(func(ctx context.Context) func() {
			ctx, cancel := context.WithTimeout(ctx, helperLimit)
			defer cancel()
			entries, outcome := a.deliver(ctx, to, device, list)
			return func() { a.pushed(device, to, entries, upTo, outcome) }
		})
	}
	if unready && !busy {
		a.fill(now)
	}
}

// fill saves an entry, because messages of groups cannot get seqs without one.
func (a *Actor) fill(now time.Time) {
	g := &a.groups
	if now.Before(g.fillAt) {
		g.next = earliest(g.next, g.fillAt)
		return
	}
	g.fillAt = now.Add(fillerWait) // unless it is saved before
	a.journal.queue = append([]*job{{op: filler{}}}, a.journal.queue...)
	a.advance(now)
	g.next = earliest(g.next, now) // a batch is saved already, and the devices need the entry
	if a.saving != nil {
		g.next = g.fillAt
	}
}

// readGroups reads what somebody needs and what is not in memory.
func (a *Actor) readGroups(attached map[userlog.DeviceID]bool, now time.Time) {
	g := &a.groups
	pages, next := a.state.GroupReads(attached, func(group string) bool {
		if g.reading[group] {
			return true
		}
		if at := g.failed[group].at; now.Before(at) {
			g.next = earliest(g.next, at)
			return true
		}
		return false
	}, now)
	g.next = earliest(g.next, next)
	for _, group := range slices.Sorted(maps.Keys(pages)) {
		if len(g.reading) >= groupReads {
			return // the end of one comes here again
		}
		a.readGroup(group, pages[group])
	}
}

func (a *Actor) readGroup(group string, p userlog.GroupPage) {
	g, state := &a.groups, a.state
	if g.reading == nil {
		g.reading, g.failed = map[string]bool{}, map[string]failure{}
	}
	g.reading[group] = true
	a.help(func(ctx context.Context) func() {
		p, err := a.groupPage(ctx, group, p)
		return func() {
			delete(g.reading, group)
			if err != nil {
				g.failed[group] = g.failed[group].again()
				a.log.Warn("cannot read the messages of a group", "group_id", group, "err", err)
				return
			}
			delete(g.failed, group)
			if a.state == state {
				a.state.GroupRead(group, p, time.Now())
				a.measure()
			}
		}
	})
}

// groupPage fills in a page. It runs in a helper.
func (a *Actor) groupPage(ctx context.Context, group string, p userlog.GroupPage) (userlog.GroupPage, error) {
	deps := a.registry.deps.Groups
	rows, more, err := deps.Rows.MessagesAfter(ctx, group, p.After, readPage)
	if err == nil && userlog.Expired(p.After, rows) {
		// Or it is not one read, and a row was saved behind it and named by a later one.
		// Whatever a row names was saved before, so a second look finds it.
		rows, more, err = deps.Rows.MessagesAfter(ctx, group, p.After, readPage)
	}
	if err != nil {
		return p, err
	}
	p.Gone, p.More, p.UpTo = userlog.Expired(p.After, rows), more, p.After
	if len(rows) == 0 {
		return p, nil
	}
	p.UpTo = rows[len(rows)-1].Entry.Seq
	versions := make([]int64, len(rows))
	for i, r := range rows {
		p.Links = append(p.Links, userlog.GroupLink{Seq: r.Entry.Seq, Prev: r.Entry.GetPrevSeq()})
		versions[i] = r.Entry.GroupVersion
	}
	stays, err := deps.Stays.Stays(ctx, group, a.user, slices.Min(versions), slices.Max(versions))
	if err != nil {
		return p, err
	}
	for _, r := range rows {
		if m := r.Entry.GetMessage(); m != nil && userlog.StayedAt(stays, r.Entry.GroupVersion, m.SavedAtMs) {
			p.Rows = append(p.Rows, r)
		}
	}
	return p, nil
}

// findInGroup searches a group for a message that a request names, from the end.
func (a *Actor) findInGroup(ctx context.Context, need *userlog.NeedGroupError) (*chatv1.LogEntry, error) {
	for before := int64(0); ; {
		rows, err := a.registry.deps.Groups.Rows.MessagesBefore(ctx, need.Group, before, readPage)
		if err != nil {
			return nil, err
		}
		for _, r := range rows {
			if r.Entry.Seq <= need.Above || r.WrittenAt.Before(need.Since) {
				return nil, nil
			}
			if r.Entry.EntryId == need.ID {
				return r.Entry, nil
			}
			before = r.Entry.Seq
		}
		if len(rows) < readPage {
			return nil, nil
		}
	}
}
