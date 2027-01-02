package control

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/gate"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/search"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/stats"
)

// graceMost is how late a stage may reach a worker that has perhaps not got it
// from the controller before. Later, it would write too much at once.
const graceMost = 2 * time.Second

// Resume goes on with a run whose controller has ended. What was decided does not
// change: the journal is played again, and then the run goes on from there. It
// takes the plan, the goals and the end from the folder of the run, and all else
// from o.
//
// If the workers have already stopped writing, or something does not fit, it ends
// the run in order. That run is not valid.
func Resume(ctx context.Context, o Options) (*Result, error) {
	var m Manifest
	if err := read(filepath.Join(o.Dir, ManifestFile), &m); err != nil {
		return nil, fmt.Errorf("control: the run ended before its first message, so it needs a new one: %w", err)
	}
	if !looks(m.Timeline) {
		return nil, errors.New("control: only a run that looks for limits can get another controller")
	}
	if _, err := os.Stat(filepath.Join(o.Dir, ResultFile)); err == nil {
		return nil, fmt.Errorf("control: the run in %s has its result already", o.Dir)
	}
	if o.Site.RunID != m.RunID || !slices.Equal(o.Site.Ordered(), m.Workers) {
		return nil, fmt.Errorf("control: the run in %s belongs to other machines", o.Dir)
	}
	if m.Arch != runtime.GOARCH {
		return nil, fmt.Errorf("control: the plan of the run in %s was made on %q, and this is %s: another kind of processor rounds differently and makes another schedule", o.Dir, m.Arch, runtime.GOARCH)
	}
	j, entries, gap, err := openJournal(o.Dir)
	if err != nil {
		return nil, err
	}
	out, err := reopen(o.Dir)
	if err != nil {
		return nil, errors.Join(err, j.close())
	}
	o.Limits, o.Seed, o.Extra, o.End, o.GoOn = m.Limits, m.Shape.Seed, m.Extra, m.End, false
	r := newRun(o, m.Timeline, out)
	r.manifest, r.start = m, m.Start
	s := o.searcher
	if s == nil {
		s = search.For(m.Timeline, m.Extra)
	}
	r.quest = newQuest(s, r.menderFor(), m.Shape, m.Timeline.Peak())
	j.watch = o.watched
	result, err := r.resume(ctx, j, entries, gap)
	return result, errors.Join(err, j.close(), out.close())
}

func (r *run) resume(ctx context.Context, j *journal, entries []entry, gap string) (*Result, error) {
	odd := []string{gap, r.replay(entries)}
	why, err := r.reload()
	if err != nil {
		return nil, err
	}
	r.journal = j
	if err := r.lead(); err != nil {
		return nil, err
	}
	if len(r.placed) == 0 {
		// No worker has heard of a stage, so the first second has not passed.
		if err := r.present(ctx); err != nil {
			return nil, fmt.Errorf("control: the run needs a new one: %w", err)
		}
		r.begin()
		if r.spot.step != nil {
			r.spot.end = r.start
		}
		return r.perform(ctx)
	}
	away := time.Duration(0)
	if len(entries) > 0 {
		away = time.Since(entries[len(entries)-1].Time)
	}
	r.decide("another controller goes on", fmt.Sprintf("it is number %d, and the last entry of the journal is %.0f s old", j.generation, away.Seconds()))
	for _, why := range append(odd, why) {
		if why != "" {
			r.broken("the journal does not fit to the run: " + why)
		}
	}
	if r.spot.loaded == nil && r.spot.halted == "" {
		if err := r.present(ctx); err != nil {
			r.broken("the new controller comes too late: " + err.Error())
		}
	}
	r.check() // what the one before had no time for
	return r.perform(ctx)
}

// present asks all workers whether they still play the run.
func (r *run) present(ctx context.Context) error {
	for i, a := range r.crew.ask(ctx) {
		err := a.err
		if err == nil {
			err = belongs(a.Status, r.manifest.Run)
		}
		switch {
		case err != nil:
		case a.Halted != "":
			err = errors.New("it has stopped writing: " + a.Halted)
		case a.Error != "":
			err = errors.New(a.Error)
		case a.State.After("playing"):
			err = fmt.Errorf("it is %s already", a.State)
		}
		if err != nil {
			return fmt.Errorf("worker %s: %w", r.crew.names[i], err)
		}
	}
	return nil
}

// replay brings the run to where the journal ends, without any effect. It says
// what does not fit, or "".
func (r *run) replay(entries []entry) (odd string) {
	q, at := r.quest, &r.spot
	at.done = map[string]done{}
	for _, e := range entries {
		why := ""
		switch {
		case e.Asked != nil:
			why = r.askAgain(*e.Asked)
			at.end, at.step, at.playing = r.start.Add(e.Asked.At), &e.Asked.Step, false
		case e.Placed != nil:
			if why = r.put(*e.Placed); why != "" {
				break
			}
			n := len(r.placed)
			at.first, at.end, at.step = n-len(e.Placed.Stages), r.placed[n-1].until, nil
			at.playing, at.sent = true, false
		case e.Sent != nil:
			at.sent = at.playing && at.first == e.Sent.First
		case e.Ended != nil:
			if e.Ended.Stage < 0 || e.Ended.Stage >= len(r.placed) {
				why = "a stage has ended that nobody has placed"
				break
			}
			r.close(*e.Ended)
			at.end, at.step, at.playing = e.Ended.Until, nil, false
		case e.Marked != nil:
			m := e.Marked
			q.add(m.Stage, mark{m.Key, m.Health, m.Ceiling, m.Why, m.Last})
		case e.Looked != nil:
			q.look(*e.Looked)
		case e.Repair != nil:
			why = r.mendAgain(*e.Repair)
		case e.Struck != nil:
			q.hit(*e.Struck)
		case e.Halted != nil:
			at.halted, at.playing = e.Halted.Why, false
		case e.Loaded != nil:
			at.loaded = e.Loaded
		case e.Done != nil:
			at.done[e.Done.Step] = *e.Done
		case e.Known != nil:
			k := e.Known
			r.fault, q.poor, q.over = cmp.Or(r.fault, k.Fault), cmp.Or(q.poor, k.Poor), cmp.Or(q.over, k.Over)
			r.urgent = cmp.Or(r.urgent, cmp.Or(k.Fault, k.Urgent))
		}
		odd = cmp.Or(odd, why)
	}
	return odd
}

// askAgain asks the search what it was asked before. It must say the same.
func (r *run) askAgain(a asked) string {
	list := make([]search.Outcome, len(a.Done))
	for i, d := range a.Done {
		list[i] = d.Outcome
		r.quest.told[d.Index] = told{d.Outcome, d.Final}
	}
	r.quest.held = a.Room.Hold
	if !same(r.quest.searcher.Next(a.At, list, a.Room), a.Step) {
		return fmt.Sprintf("after %v, the search now decides something else", a.At.Round(time.Second))
	}
	return ""
}

// mendAgain is the same for the repairs.
func (r *run) mendAgain(x repaired) string {
	q := r.quest
	d := q.mending.Next(x.Input)
	q.treated(x.Input, x.Decision)
	if x.Input.Result != nil {
		q.answer = *x.Input.Result
	}
	if !same(d, x.Decision) {
		return fmt.Sprintf("after %v, something else would be repaired now", x.Input.At.Round(time.Second))
	}
	return ""
}

func same(a, b any) bool {
	x, errX := json.Marshal(a)
	y, errY := json.Marshal(b)
	return errX == nil && errY == nil && bytes.Equal(x, y)
}

// put adds stages that were placed.
func (r *run) put(p placing) string {
	if len(p.Stages) == 0 || p.Stages[0].Index < 0 || p.Stages[0].Index > len(r.placed) {
		return "a stage is missing"
	}
	r.placed = r.placed[:p.Stages[0].Index]
	if n := len(r.placed); n > 0 {
		r.placed[n-1].until = p.Until
	}
	for _, c := range p.Stages {
		s := newStep(c)
		s.held = p.Held
		r.placed = append(r.placed, s)
	}
	return ""
}

// reload reads the windows that the workers have sent before. The others come
// again from the workers. It also completes what the controller before had begun to
// write.
func (r *run) reload() (odd string, err error) {
	windows, err := readLines[stats.Window](filepath.Join(r.Dir, WindowsFile))
	if err != nil {
		return "", err
	}
	for i, w := range windows {
		if w.Index != i {
			return fmt.Sprintf("the ten seconds number %d are missing", i), nil
		}
		r.windows = append(r.windows, w)
		r.quest.uses(w)
	}
	if len(r.placed) == 0 {
		return "", nil
	}
	short, err := readLines[Line](filepath.Join(r.Dir, RunFile))
	if err != nil {
		return "", err
	}
	for _, w := range windows[min(len(short), len(windows)):] {
		r.out.line(RunFile, r.brief(w))
	}
	told, err := readLines[Placed](filepath.Join(r.Dir, StagesFile))
	if err != nil {
		return "", err
	}
	for _, s := range r.placed {
		if !slices.ContainsFunc(told, func(p Placed) bool { return p.Index == s.Index && p.Start.Equal(s.Start) }) {
			r.out.line(StagesFile, Placed{s.Command, s.Start.Sub(r.start).Seconds()})
		}
	}
	return "", nil
}

// check looks at the windows again: the controller before may have ended between
// writing one down and looking at it.
func (r *run) check() {
	r.mu.Lock()
	windows := slices.Clone(r.windows)
	r.mu.Unlock()
	for _, w := range windows {
		if why := gate.Wrong([]stats.Window{w}); why != "" {
			r.critical(time.Duration(w.Index)*stats.Width, search.Goal, why)
			return
		}
	}
	if n := len(windows); n > 0 {
		r.badMinutes(time.Duration(windows[n-1].Index) * stats.Width)
	}
}

// rejoin takes over the stages that are played now. It returns why the load is
// over, or "".
func (r *run) rejoin(ctx context.Context, at spot) (stopped string) {
	r.mu.Lock()
	placed := slices.Clone(r.placed[min(at.first, len(r.placed)):])
	r.mu.Unlock()
	switch {
	case at.halted != "" && !at.playing:
		r.cut(ctx, at.halted)
		return at.halted
	case at.halted != "":
		if err := r.command(ctx, placed); err != nil { // it takes load away, so it is never too late
			r.broken(err.Error())
		}
		sleep(ctx, time.Until(at.end))
		return at.halted
	case !at.playing || at.sent || r.hurry() != "":
		return ""
	}
	if late := time.Since(placed[0].Start); late > graceMost {
		r.broken(fmt.Sprintf("the new controller comes too late: nobody knows which workers have the stage %s, which began %v ago", placed[0].Stage.Name, late.Round(time.Second)))
		return ""
	}
	r.decide("the stage "+placed[0].Stage.Name+" is told again", "the controller before may have ended while it did that")
	if err := r.command(ctx, placed); err != nil {
		r.broken(err.Error())
	}
	return ""
}

// unload notes that there is no more load.
func (r *run) unload(stopped string) {
	r.mu.Lock()
	r.quest.idle = true
	r.mu.Unlock()
	if r.spot.loaded == nil {
		r.jot(entry{Loaded: &loaded{stopped}})
	}
}

// fence makes this program the only controller of a run, if the run has a journal.
func fence(c *crew, dir string) (*journal, error) {
	if _, err := os.Stat(filepath.Join(dir, JournalFile)); err != nil {
		return nil, nil
	}
	j, _, _, err := openJournal(dir)
	if err != nil {
		return nil, err
	}
	r := &run{crew: c, journal: j}
	if err := r.lead(); err != nil {
		return nil, errors.Join(err, j.close())
	}
	return j, nil
}
