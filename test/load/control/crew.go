// Package control runs a plan: it prepares the workers, sends them the stages,
// watches the numbers, decides after each stage whether to go on, and collects
// the evidence at the end.
package control

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/google/uuid"
	"golang.org/x/sync/errgroup"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/access"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/evidence"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/fleet"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/site"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/worker"
)

const (
	pollEvery = time.Second
	againIn   = 200 * time.Millisecond // a command that has not arrived; later more seldom
	clockMost = 20 * time.Millisecond
	// A controller that prepares its workers asks them each second. After this
	// time it is gone.
	aliveMost = 10 * time.Second
)

// crew are all workers together.
type crew struct {
	names   []string
	clients []*worker.Client
	silent  time.Duration // who says nothing for so long is lost
}

func newCrew(s *site.Site, token access.Token) *crew {
	c := &crew{silent: silentMost}
	for _, w := range s.Ordered() {
		c.names = append(c.names, w.ID)
		c.clients = append(c.clients, worker.NewClient(w.URL, token))
	}
	return c
}

// action is something that the controller asks of a worker.
type action func(ctx context.Context, i int, w *worker.Client) error

// tell asks one worker. If nothing comes back, it asks again: all commands can be
// repeated.
func (c *crew) tell(ctx context.Context, i int, do action) error {
	end := time.Now().Add(c.silent)
	for wait := againIn; ; wait = min(2*wait, pollLimit) {
		err := do(ctx, i, c.clients[i])
		if err == nil {
			return nil
		}
		if errors.Is(err, worker.ErrOrder) || !sleep(ctx, wait) || time.Now().After(end) {
			return fmt.Errorf("%s: %w", c.names[i], err)
		}
	}
}

// sleep is false if ctx ends first.
func sleep(ctx context.Context, d time.Duration) bool {
	select {
	case <-ctx.Done():
		return false
	case <-time.After(d):
		return true
	}
}

// all does the same with every worker at once. The first error ends it.
func (c *crew) all(ctx context.Context, do action) error {
	g, ctx := errgroup.WithContext(ctx)
	for i := range c.clients {
		g.Go(func() error { return c.tell(ctx, i, do) })
	}
	return g.Wait()
}

// each is all, but a worker that fails does not stop the others. It returns one
// error, or nil, for each.
func (c *crew) each(ctx context.Context, do action) []error {
	errs := make([]error, len(c.clients))
	var g sync.WaitGroup
	for i := range c.clients {
		g.Go(func() { errs[i] = c.tell(ctx, i, do) })
	}
	g.Wait()
	return errs
}

// answer is what a worker says about itself, or why it says nothing.
type answer struct {
	worker.Status

	err error
}

func (c *crew) ask(ctx context.Context) []answer {
	ctx, cancel := context.WithTimeout(ctx, pollLimit)
	defer cancel()
	answers := make([]answer, len(c.clients))
	var g sync.WaitGroup
	for i, w := range c.clients {
		g.Go(func() { answers[i].Status, answers[i].err = w.Status(ctx) })
	}
	g.Wait()
	return answers
}

// goal is what the workers are doing in a run, and how long they may need.
type goal struct {
	state worker.State
	run   uint16
	limit time.Duration
	say   func(done, of int, trouble string) // can be nil
}

// belongs says why a worker does not play a run any more.
func belongs(s worker.Status, run uint16) error {
	switch s.Run {
	case run:
		return nil
	case 0:
		return errors.New("it was started again and has forgotten the run")
	default:
		return errors.New("another controller has taken it")
	}
}

// reached reports whether a worker has done it, or why it never will.
func (g goal) reached(s worker.Status) (bool, error) {
	if err := belongs(s, g.run); err != nil {
		return false, err
	}
	switch {
	case s.Busy != "":
		return false, nil
	case s.State == g.state:
		return true, nil
	case s.State.After(g.state):
		return false, fmt.Errorf("it is %s already", s.State)
	case s.Error != "":
		return false, errors.New(s.Error)
	}
	return false, nil
}

// reach waits until all workers have reached a goal. The first one that cannot
// ends the wait.
func (c *crew) reach(ctx context.Context, g goal) error {
	errs := make([]error, len(c.clients))
	c.await(ctx, g, errs, true)
	return errors.Join(errs...)
}

// await is reach, but it can go on with the others when some have failed. errs
// holds those that have failed before, and then all. It returns how far they
// have come.
func (c *crew) await(ctx context.Context, g goal, errs []error, together bool) (done, of int) {
	heard, end := make([]time.Time, len(errs)), time.Now().Add(g.limit)
	for i := range heard {
		heard[i] = time.Now()
	}
	for {
		var waiting []int
		trouble := ""
		done, of = 0, 0
		for i, a := range c.ask(ctx) {
			if errs[i] != nil {
				continue
			}
			there, err := false, a.err
			if err == nil {
				heard[i] = time.Now()
				done, of = done+a.Done, of+a.Of
				if a.Trouble != "" {
					trouble = c.names[i] + ": " + a.Trouble
				}
				there, err = g.reached(a.Status)
			} else if time.Since(heard[i]) < c.silent {
				err = nil
			}
			if err != nil {
				errs[i] = fmt.Errorf("%s: %w", c.names[i], err)
				if together {
					return done, of
				}
			} else if !there {
				waiting = append(waiting, i)
			}
		}
		if len(waiting) == 0 {
			return done, of
		}
		if g.say != nil {
			g.say(done, of, trouble)
		}
		if over := time.Now().After(end); over || !sleep(ctx, pollEvery) {
			why := fmt.Errorf("not %s after %v", g.state, g.limit)
			if !over {
				why = ctx.Err()
			}
			for _, i := range waiting {
				errs[i] = fmt.Errorf("%s: %w", c.names[i], why)
			}
			return done, of
		}
	}
}

// free makes sure that no worker belongs to somebody else.
func (c *crew) free(ctx context.Context) error {
	return c.all(ctx, func(ctx context.Context, _ int, w *worker.Client) error {
		for again := false; ; again = true {
			s, err := w.Status(ctx)
			switch {
			case err != nil:
				return err
			case s.Busy == "" && (s.State == worker.Idle || s.State == worker.Finished):
				return nil
			case s.State.InRun():
				return fmt.Errorf("%w: it plays another run. If nobody controls that one, it ends by itself in two minutes", worker.ErrOrder)
			case s.Silence > aliveMost.Seconds():
				return nil // who has prepared it is gone
			case again:
				return fmt.Errorf("%w: another controller prepares it", worker.ErrOrder)
			}
			if !sleep(ctx, aliveMost+pollEvery) {
				return ctx.Err()
			}
		}
	})
}

// clocks compares the clocks of all machines. Times between two workers mean
// nothing if these differ.
func (c *crew) clocks(ctx context.Context) error {
	return c.all(ctx, func(ctx context.Context, _ int, w *worker.Client) error {
		best, off := time.Hour, time.Duration(0)
		for range 5 {
			before := time.Now()
			s, err := w.Status(ctx)
			if err != nil {
				return err
			}
			if trip := time.Since(before); trip < best {
				best, off = trip, s.Now.Sub(before.Add(trip/2))
			}
		}
		if off.Abs() > clockMost+best/2 {
			return fmt.Errorf("%w: its clock is %v off", worker.ErrOrder, off)
		}
		return nil
	})
}

// paces divides a speed so that all workers are ready at the same time: those
// for calls have few accounts.
func (c *crew) paces(shape fleet.Shape, perSecond float64) []float64 {
	accounts := make([]int, len(c.clients))
	for u := range shape.Accounts() {
		accounts[shape.Owner(fleet.User(u))]++
	}
	paces := make([]float64, len(accounts))
	for i, n := range accounts {
		paces[i] = perSecond * float64(max(n, 1)) / float64(shape.Accounts())
	}
	return paces
}

// prepare makes all accounts and groups.
func (c *crew) prepare(ctx context.Context, setup worker.Setup, say func(step string, done, of int, trouble string)) error {
	paces := c.paces(setup.Shape, setup.PerSecond)
	err := c.all(ctx, func(ctx context.Context, i int, w *worker.Client) error {
		s := setup
		s.Worker, s.PerSecond = i, paces[i]
		return w.Prepare(ctx, s)
	})
	if err != nil {
		return err
	}
	// Three times as long as it should take, and some time for a slow start.
	limit := 10*time.Minute + time.Duration(3*float64(setup.Shape.Accounts())/setup.PerSecond)*time.Second
	accounts := goal{worker.Accounts, setup.Run, limit, func(done, of int, trouble string) { say("accounts", done, of, trouble) }}
	if err := c.reach(ctx, accounts); err != nil {
		return err
	}
	lists := make([][]uuid.UUID, len(c.clients))
	if err := c.all(ctx, func(ctx context.Context, i int, w *worker.Client) (err error) { lists[i], err = w.Own(ctx); return err }); err != nil {
		return err
	}
	users, err := worker.Merge(setup.Shape, lists)
	if err != nil {
		return err
	}
	if err := c.all(ctx, func(ctx context.Context, _ int, w *worker.Client) error { return w.Meet(ctx, users) }); err != nil {
		return err
	}
	groups := goal{worker.Groups, setup.Run, limit, func(done, of int, trouble string) { say("groups", done, of, trouble) }}
	if err := c.reach(ctx, groups); err != nil {
		return err
	}
	ids, err := c.groups(ctx, setup.Shape)
	if err != nil {
		return err
	}
	return c.all(ctx, func(ctx context.Context, _ int, w *worker.Client) error { return w.Join(ctx, ids) })
}

func (c *crew) groups(ctx context.Context, shape fleet.Shape) ([]uuid.UUID, error) {
	groups := make([]uuid.UUID, shape.Groups())
	var mu sync.Mutex
	err := c.all(ctx, func(ctx context.Context, _ int, w *worker.Client) error {
		made, err := w.Made(ctx)
		if err != nil {
			return err
		}
		mu.Lock()
		defer mu.Unlock()
		for g, id := range made {
			if g < 0 || g >= len(groups) || groups[g] != uuid.Nil && groups[g] != id {
				return fmt.Errorf("%w: group %d was made twice", worker.ErrOrder, g)
			}
			groups[g] = id
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	for g, id := range groups {
		if id == uuid.Nil {
			return nil, fmt.Errorf("group %d was not made", g)
		}
	}
	return groups, nil
}

const copies = 5 // tries for the evidence of a worker

// collect copies the evidence of all workers into a folder. What cannot be had
// is missing.
func (c *crew) collect(ctx context.Context, dir string) ([]evidence.Summary, error) {
	found := make([]*evidence.Summary, len(c.clients))
	errs := c.each(ctx, func(ctx context.Context, i int, w *worker.Client) error {
		s, err := w.Summary(ctx)
		if err != nil {
			return err
		}
		found[i] = &s
		for try := 1; ; try++ { // it takes longer than an order, and nobody can make it again
			err := w.Evidence(ctx, s, dir)
			if err == nil || try == copies || errors.Is(err, worker.ErrOrder) || !sleep(ctx, pollLimit) {
				return err
			}
		}
	})
	var summaries []evidence.Summary
	for _, s := range found {
		if s != nil { // an empty one would look like that of the first worker
			summaries = append(summaries, *s)
		}
	}
	return summaries, errors.Join(errs...)
}
