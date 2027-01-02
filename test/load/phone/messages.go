package phone

import (
	"encoding/json"
	"slices"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/e2e/app"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/evidence"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/fleet"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/talk"
)

// Write writes a message that was planned for due. It goes out as soon as the
// connection and the messages before it allow.
func (p *Phone) Write(m fleet.Message, content app.Content, due time.Time) {
	p.Send(Out{Message: m, Content: content, Due: due})
}

// send puts something into the outbox. It needs mu.
func (p *Phone) send(o Out, now time.Time) {
	p.seq++
	id := fleet.ID{Run: p.w.Run, From: p.User, Seq: p.seq, At: now, Away: p.link == nil || !p.link.ready}.String()
	p.waiting[id] = &written{Outgoing: p.out.Add(id, p.w.chat(o.To, o.Group), o.Content), seq: p.seq, due: o.Due, stage: uint32(p.w.stage.Load()), family: o.Family, then: o.Saved}
	r := evidence.Record{Kind: evidence.Planned, User: uint32(p.User), Seq: p.seq, Group: uint32(o.Group + 1), Due: microseconds(o.Due), At: microseconds(now)}
	if p.w.Daily {
		p.front(true, now)
		p.day.noted(now)
		p.w.Stats.Count(o.Due, dueOf[o.Family], 1)
		r.Extra = talk.Mark(o.Family, o.Size)
	}
	if o.Family.Action() {
		p.w.Stats.Count(o.Due, ActionsDue, 1)
	} else {
		p.w.Stats.Count(o.Due, Due, 1)
		p.w.Stats.Value(now, Behind, now.Sub(o.Due).Microseconds())
	}
	if o.Group < 0 {
		r.Other = uint32(o.To)
	}
	r.Stage = uint8(p.w.stage.Load())
	p.w.Log.Add(r)
	p.pump(now)
}

// record writes down the outcome of a message.
func (p *Phone) record(kind evidence.Kind, m *written, at time.Time, savedAtMS int64) {
	first := m.first
	if first.IsZero() {
		first = at
	}
	p.w.Log.Add(evidence.Record{
		Kind: kind, Tries: uint8(min(m.Tries, 255)), Stage: uint8(p.w.stage.Load()),
		User: uint32(p.User), Seq: m.seq, Due: microseconds(first), At: microseconds(at), Extra: savedAtMS,
	})
}

// pump sends what may be sent now. It needs mu.
func (p *Phone) pump(now time.Time) {
	if l := p.link; l != nil && l.ready {
		for _, m := range p.out.Next(now) {
			w := p.waiting[m.ID]
			if w == nil {
				p.w.problem("a finished message is sent again")
				continue
			}
			first := w.first.IsZero()
			if first {
				w.first = now
			}
			switch action := w.family.Action(); {
			case first && !action:
				p.w.Stats.Count(now, Sent, 1)
				p.w.Stats.Value(now, Lag, now.Sub(w.due).Microseconds())
			case !first && action:
				p.w.Stats.Count(now, ActionsRetried, 1)
			case !first:
				p.w.Stats.Count(now, Retried, 1)
			}
			var prev *string
			if before := m.Prev(); before != "" {
				prev = &before
			}
			p.enqueue(l, "msg.send", m.ID, map[string]any{"chat": m.Chat, "prev_id": prev, "content": m.Content})
		}
	}
	if len(p.waiting) > 0 && !p.looking {
		p.looking = true
		time.AfterFunc(lookAgain, func() {
			p.mu.Lock()
			defer p.mu.Unlock()
			p.looking = false
			p.pump(time.Now())
		})
	}
}

// saved handles a single tick. It needs mu.
func (p *Phone) saved(id string, savedAtMS int64, now time.Time) {
	m := p.waiting[id]
	p.out.Saved(id, savedAtMS)
	p.agree()
	if m == nil {
		return
	}
	delete(p.waiting, id)
	p.record(evidence.Ack, m, now, savedAtMS)
	s := p.w.Stats
	if m.then != nil {
		m.then(id, m.seq, now)
	}
	if p.w.Daily {
		s.Count(now, confirmedOf[m.family], 1)
		if !m.first.IsZero() {
			s.Time(tickOf[m.family], m.first, now)
		}
	}
	if m.family.Action() {
		s.Count(now, ActionsConfirmed, 1)
		return
	}
	s.Count(now, Confirmed, 1)
	if m.stage == uint32(p.w.stage.Load()) {
		s.Count(now, OfStage, 1)
		s.Count(now, Seconds[max(int(now.Sub(p.w.Start)/time.Second), 0)%len(Seconds)], 1)
	}
	if now.Sub(m.due) <= FirstTryLimit {
		s.Time(SincePlan, m.due, now)
	} else {
		s.Count(now, TooLate, 1)
		// The backend has the same two seconds as always, from the moment in which the
		// phone may connect again. It must take the connection back in them.
		if p.rest.held(m) && now.Sub(p.rest.to) <= FirstTryLimit {
			s.Count(m.due, CutOff, 1)
		}
	}
	if m.first.IsZero() { // saved by a connection whose answer was lost
		return
	}
	s.Time(Tick, m.first, now)
	s.Time(Total, m.first, m.first.Add(now.Sub(m.due)))
	if m.Tries == 1 && now.Sub(m.first) <= FirstTryLimit {
		s.Count(m.first, FirstTry, 1)
	}
	if p.User < 2 {
		s.Time(PairTick, m.first, now)
	}
}

// agree looks whether the answers of the server fit together. It needs mu.
func (p *Phone) agree() {
	if n := p.out.Contradictions(); n > p.disputed {
		p.disputed = n
		p.w.problem("two answers about the same message do not fit together")
	}
}

// settled writes down that a message was refused for good. It needs mu.
func (p *Phone) settled(id string, now time.Time) {
	if m := p.waiting[id]; m != nil && m.Outgoing.Refused != "" {
		delete(p.waiting, id)
		p.record(evidence.Refused, m, now, 0)
		if m.family.Action() {
			p.w.Stats.Count(now, ActionsRefused, 1)
			return
		}
		p.w.Stats.Count(now, Refused, 1)
	}
}

func (p *Phone) receive(l *link, f app.Frame, now time.Time) {
	p.mu.Lock()
	if answer := l.answers[f.ID]; f.ID != "" && answer != nil {
		delete(l.answers, f.ID)
		p.mu.Unlock()
		answer <- f // has room for one
		return
	}
	defer p.mu.Unlock()
	switch f.Type {
	case "welcome":
		if l.ready {
			return
		}
		l.ready = true
		l.welcomed()
		p.w.Stats.Count(now, Opened, 1)
		p.w.Stats.Time(Connect, l.since, now)
		if !p.lostAt.IsZero() {
			p.w.Stats.Time(Back, p.lostAt, now)
			p.lostAt = time.Time{}
		}
		l.since, l.news, l.fetched = now, now, now
		p.day.away = false // hello has said so
		p.pump(now)
		p.tell(now)
	case "log.batch":
		p.batch(l, f.Data, now)
	case "msg.ack":
		var ack struct {
			SavedAtMS int64 `json:"saved_at_ms"`
		}
		if json.Unmarshal(f.Data, &ack) != nil || ack.SavedAtMS == 0 {
			p.w.problem("a msg.ack has no time")
			return
		}
		p.saved(f.ID, ack.SavedAtMS, now)
		p.pump(now)
	case "msg.reject":
		var reject struct {
			Reason string  `json:"reason"`
			LastID *string `json:"last_id"`
		}
		if json.Unmarshal(f.Data, &reject) != nil || reject.Reason == "" {
			p.w.problem("a msg.reject has no reason")
			return
		}
		last := ""
		if reject.LastID != nil {
			last = *reject.LastID
		}
		p.w.Stats.Count(now, label("reject", reject.Reason), 1)
		p.out.Rejected(f.ID, reject.Reason, last, now)
		p.agree()
		p.settled(f.ID, now)
		p.pump(now)
	case "error":
		var e app.FrameError
		if json.Unmarshal(f.Data, &e) != nil || e.Code == "" {
			p.w.problem("an error frame has no code")
			return
		}
		p.w.Stats.Count(now, label("error", e.Code), 1)
		p.out.Failed(f.ID, e.Code, e.Retry, time.Duration(e.RetryAfter)*time.Millisecond, now)
		p.settled(f.ID, now)
	case "call.incoming", "call.ringing", "call.accepted", "call.stopped", "call.signal", "call.available":
		if p.w.OnCall != nil {
			p.w.OnCall(p, f)
		}
	case "presence.update":
		p.w.Stats.Count(now, "presence", 1)
		if p.User == 0 {
			p.w.pairPresence(f.Data, now)
		}
	case "typing.update":
		p.w.Stats.Count(now, "typing", 1)
	case "pong", "ok":
	default:
		p.w.Stats.Count(now, "other_frames", 1)
	}
}

// batch handles entries of the log. It needs mu.
func (p *Phone) batch(l *link, data json.RawMessage, now time.Time) {
	if l.left {
		return // it was not saved, so it comes again at the next visit
	}
	var batch struct {
		Entries []app.Entry `json:"entries"`
	}
	if json.Unmarshal(data, &batch) != nil || len(batch.Entries) == 0 {
		p.w.problem("a log.batch is not that of the contract")
		return
	}
	l.news = now
	pump := false
	for i := range batch.Entries {
		e := &batch.Entries[i]
		again := e.Seq <= p.savedSeq
		p.savedSeq = max(p.savedSeq, e.Seq)
		switch {
		case e.Message != nil && (e.Own || e.Message.SenderDeviceID == p.session.Device.String()):
			p.saved(e.Message.MessageID, e.Message.SavedAtMS, now)
			pump = true
		case e.Message != nil:
			p.message(l, e.Message, again, now)
		case !again && len(e.Receipts) > 0:
			p.receipts(e.Receipts, now)
		case !again && e.MissedCall != nil:
			p.w.Stats.Count(now, "missed_calls", 1)
		}
	}
	if !p.ackDue {
		p.ackDue = true
		time.AfterFunc(ackAfter, p.acknowledge)
	}
	if pump {
		p.pump(now)
	}
}

func (p *Phone) acknowledge() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.ackDue = false
	if p.link != nil && p.link.ready {
		p.enqueue(p.link, "log.ack", "", map[string]any{"seq": p.savedSeq})
	}
}

// message handles what somebody else has written. It needs mu.
func (p *Phone) message(l *link, m *app.LogMessage, again bool, now time.Time) {
	r := evidence.Record{Kind: evidence.Received, Stage: uint8(p.w.stage.Load()), User: uint32(p.User), At: microseconds(now), Extra: m.SavedAtMS}
	s := p.w.Stats
	id, ours := fleet.ParseID(m.MessageID)
	if ours && id.Run != p.w.Run { // the same accounts were used before
		s.Count(now, "of_earlier_runs", 1)
		return
	}
	group := fleet.Group(-1)
	known := ours && int(id.From) < len(p.w.users) && p.w.UserID(id.From) == m.SenderID
	if m.Chat.Kind == app.GroupChat {
		g, ok := p.w.indexes[parse(m.Chat.ID)]
		group, known = g, known && ok
	} else {
		known = known && m.Chat.ID == m.SenderID
	}
	r.Other, r.Seq, r.Group, r.Due = uint32(id.From), id.Seq, uint32(group+1), microseconds(id.At)
	if !known {
		r.Flags |= evidence.WrongID
		s.Count(now, Unknown, 1)
		p.w.Log.Add(r)
		return
	}
	if m.PrevID != nil {
		if before, ok := fleet.ParseID(*m.PrevID); ok && before.Run == p.w.Run {
			r.Prev = before.Seq
		}
	}
	// What was saved while the phone was connected should have come then: its
	// time counts, also if it comes only now.
	live := m.SavedAtMS >= l.since.UnixMilli()
	overdue := !live && p.wasUp(m.SavedAtMS)
	what := family(id.From, m.Content)
	switch {
	case again:
		r.Flags |= evidence.Repeated
		s.Count(now, Resent, 1)
	case overdue:
		r.Flags |= evidence.CatchUp | evidence.Overdue
		s.Count(now, Overdue, 1)
	case !live && what.Action():
		r.Flags |= evidence.CatchUp
	case !live:
		r.Flags |= evidence.CatchUp
		s.Count(now, Waited, 1)
		s.Time(CatchUp, l.since, now)
		if p.w.Shape.Offline(p.User) {
			s.Count(now, Fetched, 1)
			s.Count(now, FetchTime, now.Sub(l.fetched).Microseconds())
			l.fetched = now
		}
	}
	p.w.Log.Add(r)
	if again {
		return
	}
	p.follow(chain{id.From, group}, id.Seq, r.Prev, now)
	if p.w.Daily {
		s.Count(now, copiesOf[what], 1)
		if m.Content != nil {
			p.remember(Arrival{id.From, id.Seq, group, now, m})
		}
	}
	if p.w.OnMessage != nil {
		p.w.OnMessage(p, Arrival{id.From, id.Seq, group, now, m})
	}
	if what.Action() {
		return
	}
	s.Count(now, Copies, 1)
	if !live && !overdue || id.Away || p.guest() {
		return // the time says nothing about the backend: a guest first gets what has waited
	}
	name := Direct
	if group >= 0 {
		name = InGroup
		if kind, _ := p.w.Shape.Find(group); kind == fleet.HotGroup {
			name = InHuge
		}
	}
	s.Time(name, id.At, now)
	if p.User < 2 && id.From < 2 {
		s.Time(PairShown, id.At, now)
	}
	if !p.w.Daily && id.Seq%readShare == 0 && now.Sub(p.sawAt) >= readEvery {
		p.sawAt = now
		p.enqueue(l, "chat.read", m.MessageID+"/read", map[string]any{
			"chat": m.Chat, "read": []app.ReadUpTo{{SenderID: m.SenderID, UpTo: app.Position{SavedAtMS: m.SavedAtMS, MessageID: m.MessageID}}},
		})
	}
}

// follow looks for holes: a message says which one came before it, so a lost
// one is noticed at the next. The audit is what counts in the end, but this
// stops a run early.
func (p *Phone) follow(c chain, seq, prev uint32, now time.Time) {
	at := p.chains[c]
	last := at.seq
	at.seq = max(last, seq)
	p.chains[c] = at
	if p.w.Daily {
		p.whole(c, seq, prev, last, now)
	}
	if g, ok := p.gaps[c]; ok {
		if seq == g.needs {
			delete(p.gaps, c)
		} else if now.Sub(g.since) > gapWait {
			delete(p.gaps, c)
			p.w.Stats.Count(now, Gaps, 1)
		}
	}
	if prev > last && seq > prev {
		if p.gaps == nil {
			p.gaps = map[chain]gap{}
		}
		if _, ok := p.gaps[c]; !ok {
			p.gaps[c] = gap{prev, now}
			time.AfterFunc(gapWait, func() { p.missing(c, prev) })
		}
	}
}

func (p *Phone) missing(c chain, needs uint32) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if g, ok := p.gaps[c]; ok && g.needs == needs {
		delete(p.gaps, c)
		p.w.Stats.Count(time.Now(), Gaps, 1)
	}
}

func (p *Phone) receipts(all []app.Receipt, now time.Time) {
	s := p.w.Stats
	s.Count(now, Receipts, int64(len(all)))
	for i := range all {
		p.ticked(&all[i])
		if r := &all[i]; r.Kind == app.Delivered && r.Chat.Kind == app.DirectChat {
			if id, ok := fleet.ParseID(r.UpTo.MessageID); ok && id.Run == p.w.Run && id.From == p.User && !id.Away {
				if to, ok := p.w.UserOf(r.FromUserID); ok && !p.w.Shape.Offline(to) {
					s.Time(TwoTicks, id.At, now)
				}
			}
		}
	}
}

// ticked remembers the last ticks for the audit. Groups of thousands are left
// out: their ticks would fill the memory. It needs mu.
func (p *Phone) ticked(r *app.Receipt) {
	id, ok := fleet.ParseID(r.UpTo.MessageID)
	by, known := p.w.UserOf(r.FromUserID)
	if !ok || !known || id.Run != p.w.Run || id.From != p.User {
		return
	}
	c := chain{by, -1}
	if r.Chat.Kind == app.GroupChat {
		g, ok := p.w.indexes[parse(r.Chat.ID)]
		if kind, _ := p.w.Shape.Find(g); !ok || kind == fleet.HotGroup {
			return
		}
		c.group = g
	}
	if p.ticks == nil {
		p.ticks = map[chain]ticks{}
	}
	t := p.ticks[c]
	if r.Kind == app.Delivered {
		t.delivered = max(t.delivered, id.Seq)
	} else {
		t.read = max(t.read, id.Seq)
	}
	p.ticks[c] = t
}

// Kinds lists the names of times that Stats has for messages, for reports.
var Kinds = slices.Clip([]string{Behind, Lag, Tick, Total, Direct, InGroup, InHuge, TwoTicks, Connect, Back, CatchUp, Refresh, Watch, PairTick, PairShown})
