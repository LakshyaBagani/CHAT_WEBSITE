package worker

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/time/rate"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/evidence"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/phone"
)

const (
	// Without anything new for this time, a phone has everything. The backend can
	// need five seconds until it tries again to connect a phone with its messages.
	quiet     = 15 * time.Second
	syncLimit = 90 * time.Second // for one phone
	syncTries = 3
)

// catchUp opens the app of everybody who has been away, until nothing new comes.
func (p *play) catchUp(ctx context.Context, perSecond float64, longest time.Duration) error {
	if perSecond <= 0 {
		return errors.New("the pace for catching up is missing")
	}
	ctx, cancel := context.WithTimeout(ctx, longest)
	defer cancel()
	p.leave.Wait()
	var away []*phone.Phone
	for i, u := range p.users {
		if (i < int(p.most.Load()) || p.setup.Shape.Offline(u)) && !p.phones[i].Online() {
			p.phones[i].Close() // it can be waiting to connect again
			away = append(away, p.phones[i])
		}
	}
	p.of.Store(int64(len(away)))
	for range syncTries {
		away = p.sync(ctx, away, perSecond)
		if len(away) == 0 || ctx.Err() != nil {
			break
		}
	}
	return nil // the counts say whether some are missing
}

// sync returns the phones for which it did not work.
func (p *play) sync(ctx context.Context, phones []*phone.Phone, perSecond float64) (failed []*phone.Phone) {
	limit := rate.NewLimiter(rate.Limit(perSecond), 1)
	var g sync.WaitGroup
	var mu sync.Mutex
	fail := func(ph *phone.Phone) {
		mu.Lock()
		defer mu.Unlock()
		failed = append(failed, ph)
	}
	for _, ph := range phones {
		if limit.Wait(ctx) != nil {
			fail(ph)
			continue
		}
		g.Go(func() {
			ph.Open(context.WithoutCancel(ctx))
			defer ph.Close()
			if !p.until(ctx, syncLimit, func() bool { return ph.Unsent() == 0 && ph.Quiet() > quiet }) {
				fail(ph)
				return
			}
			p.done.Add(1)
		})
	}
	g.Wait()
	return failed
}

// finish closes all apps and the evidence.
func (p *play) finish() (evidence.Summary, error) {
	p.once.Do(func() {
		p.track.end()
		p.calls.Close()
		p.stop()
		p.work.Wait()
		p.extras.work.Wait()
		p.leave.Wait()
		var g sync.WaitGroup
		var next atomic.Int64
		for range closing {
			g.Go(func() {
				for i := next.Add(1) - 1; int(i) < len(p.phones); i = next.Add(1) - 1 {
					p.phones[i].Close()
					p.phones[i].Finish()
				}
			})
		}
		g.Wait()
		p.world.Stats.End(p.gauges)
		p.summary, p.ended = p.world.Log.Close()
	})
	return p.summary, p.ended
}

func (p *play) close() { _, _ = p.finish() }
