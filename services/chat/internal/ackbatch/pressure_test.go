package ackbatch

import (
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/metrics"
)

// D01: the exact bytes at which something changes, for the budget of 64 MiB.
func TestD01Marks(t *testing.T) {
	m := newMarks(64 << 20)
	if m != (marks{drain: 46_976_205, drainEnds: 40_265_319, throttle: 60_397_978, throttleEnds: 53_687_092}) {
		t.Fatalf("marks %+v", m)
	}
	for _, tt := range []struct {
		now   level
		bytes int64
		want  level
	}{
		{calm, 0, calm}, {calm, 46_976_204, calm}, {calm, 46_976_205, draining}, {calm, 46_976_206, draining},
		{calm, 60_397_977, draining}, {calm, 60_397_978, throttled}, {calm, 60_397_979, throttled},
		{draining, 60_397_977, draining}, {draining, 60_397_978, throttled},
		{draining, 40_265_320, draining}, {draining, 40_265_319, draining}, {draining, 40_265_318, calm},
		{throttled, 53_687_093, throttled}, {throttled, 53_687_092, throttled}, {throttled, 53_687_091, draining},
		{throttled, 40_265_318, calm}, {throttled, 67_108_864, throttled},
	} {
		if got := m.next(tt.now, tt.bytes); got != tt.want {
			t.Errorf("%v with %d bytes: %v, want %v", tt.now, tt.bytes, got, tt.want)
		}
	}
	if m := newMarks(10); m != (marks{drain: 7, drainEnds: 6, throttle: 9, throttleEnds: 8}) {
		t.Errorf("a small budget: %+v", m)
	}
}

// slow lets one user save at a time and never makes a batch due by itself.
func slow(bytes int64) Config {
	return Config{Acks: 1 << 30, Delay: time.Hour, Bytes: bytes, Writes: 1}
}

// D01: reservations that end one byte below, exactly at, and one byte above the
// limit, with the real budget and with a small one.
func TestD01TheLimitIsExact(t *testing.T) {
	size := int64(oneAck)
	for _, users := range []int64{40, (64 << 20) / size} {
		for _, tt := range []struct {
			spare int64 // of the limit, if all users are in
			last  bool  // the last one fits
		}{{1, true}, {0, true}, {-1, false}} {
			t.Run(fmt.Sprintf("%d users, %+d bytes", users, tt.spare), func(t *testing.T) {
				b := newBench(t, slow(users*size+tt.spare))
				for i := range users - 1 {
					b.add(nil, true)
					if i%500 == 0 {
						b.verify()
					}
				}
				ticket, err := b.Add(nil, true)
				b.verify()
				if tt.last != (err == nil) || tt.last != (ticket != nil) || !tt.last && !errors.Is(err, ErrFull) {
					t.Errorf("the last one: %v", err)
				}
				// Now there is certainly no room for another one.
				before := b.Load().Bytes
				if _, err := b.Add(nil, true); !errors.Is(err, ErrFull) {
					t.Errorf("one more: %v", err)
				}
				if after := b.Load().Bytes; after != before || after > users*size+tt.spare {
					t.Errorf("%d bytes, before %d", after, before)
				}
			})
		}
	}
}

// D01: the real budget with the real limits: what happens at each mark.
func TestD01PressureWithTheRealBudget(t *testing.T) {
	c := production
	c.Acks, c.Delay = 1<<30, time.Hour // only pressure can make a batch due
	b := newBench(t, c)
	size := int64(oneAck)
	var tickets []*Ticket
	now := func() metrics.AckLoad { // without a look at every user
		b.mu.Lock()
		defer b.mu.Unlock()
		return metrics.AckLoad{Bytes: b.used, Level: int(b.level)}
	}
	fill := func(upTo int64) { // to the last user before a mark
		for now().Bytes+size < upTo {
			tickets = append(tickets, b.add(nil, true))
		}
		b.verify()
	}
	fill(46_976_205)
	if l := b.Load(); l.Level != 0 || l.Saving+l.Due != 0 {
		t.Fatalf("below 70%%: %+v", l)
	}
	tickets = append(tickets, b.add(nil, true))
	if l := b.Load(); l.Level != 1 || l.Saving != 64 || l.Due != len(tickets)-64 || l.Open != 0 {
		t.Fatalf("at 70%%: %+v, want everybody due", l)
	}
	if !calledNow(tickets[0]) || !calledNow(tickets[63]) || calledNow(tickets[64]) {
		t.Fatal("not the oldest ones first")
	}
	if b.Throttled() {
		t.Error("messages are refused at 70%")
	}
	fill(60_397_978)
	if b.Throttled() {
		t.Error("messages are refused below 90%")
	}
	tickets = append(tickets, b.add(nil, true))
	if !b.Throttled() || b.Load().Level != 2 {
		t.Error("messages are not refused at 90%")
	}
	for { // acks still come in, up to the limit
		ticket, err := b.Add(nil, true)
		if err != nil {
			break
		}
		tickets = append(tickets, ticket)
	}
	b.verify()
	if l := b.Load(); l.Bytes > 64<<20 || l.Bytes+size <= 64<<20 || l.PeakBytes != l.Bytes {
		t.Fatalf("full: %+v", l)
	}

	// It is released in steps, and each level ends well below its beginning.
	calmAt, freeAt := int64(0), int64(0)
	for i, ticket := range tickets {
		ticket.saved()
		if i%200 == 0 {
			b.verify()
		}
		if l := now(); freeAt == 0 && !b.Throttled() {
			freeAt = l.Bytes
		} else if calmAt == 0 && l.Level == 0 {
			calmAt = l.Bytes
		}
	}
	if freeAt >= 53_687_092 || freeAt < 53_687_092-size || calmAt >= 40_265_319 || calmAt < 40_265_319-size {
		t.Errorf("messages were accepted again at %d bytes, and it was calm at %d", freeAt, calmAt)
	}
	b.verify()
	v := b.read()
	if b.Load().Bytes != 0 || v["chat_ack_level_changes_total draining"] != 2 || v["chat_ack_level_changes_total throttled"] != 1 || v["chat_ack_level_changes_total calm"] != 1 {
		t.Errorf("at the end %+v, %v", b.Load(), v)
	}
}

// D02: many actors want the last bytes.
func TestD02OnlyWhatFitsIsAccepted(t *testing.T) {
	const fit, actors = 100, 400
	size := int64(oneAck)
	c := slow(fit * size)
	c.Writes = 8
	b := newBench(t, c)
	var wg sync.WaitGroup
	var mu sync.Mutex
	var in []*Ticket
	refused := 0
	begin := make(chan struct{})
	for range actors {
		wg.Go(func() {
			<-begin
			ticket, err := b.Add(nil, true)
			mu.Lock()
			defer mu.Unlock()
			switch {
			case err == nil:
				in = append(in, ticket)
			case errors.Is(err, ErrFull) && ticket == nil:
				refused++
			default:
				b.t.Error(err)
			}
		})
	}
	close(begin)
	wg.Wait()
	b.verify()
	if len(in) != fit || refused != actors-fit || b.Load().Bytes != fit*size || b.Load().PeakBytes != fit*size {
		t.Fatalf("%d accepted, %d refused, %+v", len(in), refused, b.Load())
	}

	// Those who were accepted keep their place.
	for _, ticket := range in {
		ticket.saved()
	}
	b.verify()
	if b.Load().Bytes != 0 {
		t.Error("memory is still reserved")
	}
}

// D04: again and again up to the limit and down, with failures and retries.
func TestD04PressureComesAndGoes(t *testing.T) {
	const fit = 200
	size := int64(oneAck)
	c := slow(fit * size)
	c.Writes = 8
	b := newBench(t, c)
	const rounds = 50
	for round := range rounds {
		var tickets []*Ticket
		for {
			ticket, err := b.Add(nil, true)
			if err != nil {
				break
			}
			tickets = append(tickets, ticket)
		}
		b.verify()
		// Under pressure all are called sooner or later. Some fail first.
		for step := 0; b.Load().Bytes > 0; step++ {
			if step > 100*fit {
				t.Fatalf("round %d: nobody is called any more, %+v", round, b.Load())
			}
			for i, ticket := range tickets {
				if ticket == nil || !calledNow(ticket) {
					continue
				}
				if (i+step+round)%3 == 0 {
					ticket.Failed()
					ticket.tryNow()
					continue
				}
				ticket.saved()
				tickets[i] = nil
			}
			if b.Load().Level == 0 { // calm: the rest would wait for its time
				for _, ticket := range tickets {
					ticket.tryNow()
				}
			}
		}
		b.verify()
	}
	if b.Load() != (metrics.AckLoad{PeakBytes: fit * size, Limit: fit * size}) {
		t.Errorf("at the end %+v", b.Load())
	}
	// One change up and one down for each mark and round, no more.
	if v := b.read(); v.Sum("chat_ack_level_changes_total") != 4*rounds {
		t.Errorf("%v changes of the level in %d rounds", v.Sum("chat_ack_level_changes_total"), rounds)
	}
}

// When memory is short and the database works again, those who failed need not
// wait for their time.
func TestSuccessCallsThoseWhoFailed(t *testing.T) {
	b := newBench(t, slow(20*oneAck))
	var tickets []*Ticket
	for range 20 {
		tickets = append(tickets, b.add(nil, true))
	}
	for _, ticket := range tickets {
		if !calledNow(ticket) {
			t.Fatal("not called under pressure")
		}
		ticket.Failed()
	}
	if l := b.Load(); l.Retrying != 20 || l.Saving != 0 {
		t.Fatalf("%+v", l)
	}
	tickets[3].tryNow() // the time of this one has come
	if !calledNow(tickets[3]) {
		t.Fatal("not called")
	}
	tickets[3].saved()
	saved := 1
	for again := true; again; {
		again = false
		for _, ticket := range tickets {
			if calledNow(ticket) {
				ticket.saved()
				saved, again = saved+1, true
			}
		}
	}
	b.verify()
	if l := b.Load(); l.Level != 0 || saved != 9 { // 11 of 20 are below 60%
		t.Errorf("%d saved, %+v; want them to go on until it is calm", saved, l)
	}
}
