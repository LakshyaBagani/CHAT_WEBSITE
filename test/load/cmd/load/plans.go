package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/fleet"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/search"
)

// planFlags choose a plan. They change what the config file says.
func planFlags(f *flag.FlagSet, profile *string, o *plan.Options) {
	f.StringVar(profile, "profile", *profile, "one of "+strings.Join(plan.Profiles, ", "))
	f.BoolVar(&o.Stretch, "stretch", o.Stretch, "climb: even more messages at 150,000 users")
	f.BoolVar(&o.Skew, "skew", o.Skew, "core and climb: a few users and groups get most of the traffic")
	f.BoolVar(&o.Reconnect, "reconnect", o.Reconnect, "core and climb: 10,000 phones lose their connection at once")
	f.BoolVar(&o.Pause, "pause", o.Pause, "core and climb: a Chat master is paused; needs -pause-command")
	f.BoolVar(&o.Break, "break", o.Break, "sudden random waves that grow until something fails")
	f.BoolVar(&o.Faults, "faults", o.Faults, "plans with a fixed crowd: at the end, break one thing after the other")
	f.IntVar(&o.Seed, "seed", o.Seed, "of the waves; the same seed gives the same waves")
	f.StringVar(&o.Steps, "steps", o.Steps, plan.P0+": the JSON `file` with its stages; default: what "+stepsSetting+" says")
}

// stepsSetting is the setting with the file of p0, for scripts that start many runs.
const stepsSetting = "LOAD_STEPS"

// findSteps looks for the file of a plan that has its stages in one.
func findSteps(profile string, o *plan.Options) {
	if profile == plan.P0 && o.Steps == "" {
		o.Steps = os.Getenv(stepsSetting)
	}
}

// noticed is how long a run takes to end a stage that goes wrong: two bad minutes,
// and some seconds until the workers know.
const noticed = 130 * time.Second

// repaired is how long the repair lasts that a dry run plays: a minute of waiting,
// a restart, and two minutes in which all is well.
const repaired = 5 * time.Minute

// usualExtra is the extra time if nobody says another one: 2 hours for the big
// plan, and less in proportion for a short one.
func usualExtra(t plan.Timeline) time.Duration {
	return (t.Length() * 120 / 255).Truncate(time.Second)
}

func dryRun(_ context.Context, args []string) error {
	profile, o := plan.Small, plan.Options{}
	chats, medias := 1, 1
	var backend search.Model
	var file string
	var broken time.Duration
	extra := time.Duration(-1)
	err := options("dry-run", args, func(f *flag.FlagSet) {
		planFlags(f, &profile, &o)
		f.IntVar(&chats, "workers", chats, "workers that write")
		f.IntVar(&medias, "media-workers", medias, "workers that call")
		f.Float64Var(&backend.Sends, "if-sends", 0, "a plan that looks for limits: show the way of the run if the backend can take only so many messages a second")
		f.IntVar(&backend.Users, "if-users", 0, "the same for connected users")
		f.DurationVar(&extra, "extra", extra, "how much longer than the plan the load may last, for small steps, repairs and long holds; negative: what is usual for the plan")
		f.DurationVar(&broken, "repair-at", 0, "show the way of the run if a program ends at this `time` and is started again")
		f.StringVar(&file, "json", "", "also write the stages with their times into this `file`")
	})
	if err != nil {
		return err
	}
	if backend.Sends < 0 || backend.Users < 0 {
		return errors.New("-if-sends and -if-users cannot be negative")
	}
	if broken < 0 || broken != broken.Truncate(time.Second) || extra > 0 && extra != extra.Truncate(time.Second) {
		return errors.New("-repair-at and -extra are whole seconds, and -repair-at cannot be negative")
	}
	findSteps(profile, &o)
	t, err := plan.New(profile, o)
	if err != nil {
		return err
	}
	shape := fleet.ShapeFor(t, uint64(o.Seed), chats, medias)
	if err := shape.Check(); err != nil {
		return err
	}
	supposed := backend.Sends > 0 || backend.Users > 0 || broken > 0
	if supposed && t[0].Phase == plan.NoPhase {
		return fmt.Errorf("the plan %s does not depend on the backend, so -if-sends, -if-users and -repair-at change nothing", profile)
	}
	way := asPlanned(t)
	if supposed {
		if backend.Notice, backend.Extra = noticed, extra; extra < 0 {
			backend.Extra = usualExtra(t)
		}
		backend.Waits = backend.Sends > 0
		if broken > 0 {
			backend.Repairs = []search.Repair{{At: broken, For: repaired, Late: true}}
		}
		way = backend.Try(t)
		fmt.Println(supposition(backend))
	}
	if err := table(os.Stdout, way); err != nil {
		return err
	}
	if supposed {
		findings(os.Stdout, way)
	}
	t = way.Timeline()
	peak := t.Peak()
	fmt.Printf("\n%s: %.0f messages in %s, up to %d users and %.4g messages a second.\n", profile, t.Messages(), clock(t.Length()), peak.Users, peak.Sends)
	fmt.Printf("%d accounts and %d groups for %d workers.\n", shape.Accounts(), shape.Groups(), shape.Workers())
	if supposed {
		fmt.Println("Nothing was measured: this is only the way that the search would go.")
	}
	if file == "" {
		return nil
	}
	return writeStages(file, way)
}

// asPlanned is the way on which everything is healthy.
func asPlanned(t plan.Timeline) (w search.Way) {
	var at time.Duration
	before := t[0].Level
	for i, s := range t {
		o := search.Outcome{Index: i, Stage: s, Level: s.Level, From: at, To: at + s.Length()}
		w.Ran = append(w.Ran, search.Ran{Outcome: o, Before: before})
		at, before = o.To, s.Level
	}
	return w
}

func supposition(m search.Model) string {
	var limits, all []string
	if m.Sends > 0 {
		limits = append(limits, fmt.Sprintf("%.6g messages a second", m.Sends))
	}
	if m.Users > 0 {
		limits = append(limits, fmt.Sprintf("%d connected users", m.Users))
	}
	if len(limits) > 0 {
		all = append(all, "the backend could take only "+strings.Join(limits, " and "))
		if m.Waits {
			all[0] += " and did the rest later"
		}
	}
	for _, r := range m.Repairs {
		all = append(all, fmt.Sprintf("a program ended after %s and was well again %s later", clock(r.At), clock(r.For)))
	}
	return fmt.Sprintf("NOTHING WAS MEASURED. This is the way of the run if %s. It may last %s longer than the plan.\n", strings.Join(all, ", and if "), clock(m.Extra))
}

func clock(d time.Duration) string {
	return fmt.Sprintf("%d:%02d:%02d", int(d.Hours()), int(d.Minutes())%60, int(d.Seconds())%60)
}

// table prints the stages, and the decisions between them.
func table(to io.Writer, w search.Way) error {
	phases := w.Ran[0].Stage.Phase != plan.NoPhase
	out := tabwriter.NewWriter(to, 0, 0, 2, ' ', tabwriter.AlignRight)
	head := "from\tto\tusers\twriters\tmessages/s\tcalls\tgroup calls\tmessages\tstage\t"
	if phases {
		head = "row\tphase\t" + head
	}
	if len(w.Axes) > 0 {
		head += "supposed\t"
	}
	fmt.Fprintln(out, head)
	for i, r := range w.Ran {
		s, l := w.Timeline()[i], r.Level
		if phases {
			row := fmt.Sprint(s.Row)
			if s.Row == 0 {
				row = "added"
			}
			fmt.Fprintf(out, "%s\t%s\t", row, s.Phase)
		}
		fmt.Fprintf(out, "%s\t%s\t%d\t%d\t%.4g\t%d\t%d\t%.0f\t%s\t", clock(r.From), clock(r.To), l.Users, l.Senders, l.Sends, l.PairCalls, l.GroupRooms, s.Sent(r.Before, s.Length()), s.Name)
		if len(w.Axes) > 0 {
			fmt.Fprintf(out, "%s\t", r.Health)
		}
		fmt.Fprintln(out)
	}
	return out.Flush()
}

// findings prints why the search went this way, and what it would say.
func findings(to io.Writer, w search.Way) {
	fmt.Fprintln(to, "\nDecisions:")
	for _, n := range w.Notes {
		fmt.Fprintf(to, "  %s  %s: %s\n", clock(n.At), n.What, n.Why)
	}
	fmt.Fprintln(to, "\nWhat the search would find:")
	for _, a := range w.Axes {
		if a.Phase == plan.Recovery {
			continue
		}
		fmt.Fprintf(to, "  %s, ended by: %s\n", a.Phase, a.Ceiling)
		if a.Class != "" {
			fmt.Fprintf(to, "    result: %s\n", a.Class)
		}
		if a.Label != "" {
			fmt.Fprintf(to, "    %s\n", a.Label)
		}
		for _, p := range []struct {
			name  string
			point *search.Point
		}{{"best healthy load", a.Best}, {"longest healthy hold", a.Held}, {"burst", a.Burst}, {"first failure", a.Coarse}, {"lowest failed load", a.Failed}} {
			if x := p.point; x != nil {
				fmt.Fprintf(to, "    %-21s %7d users, %7.6g messages/s, %5.0f s, %s\n", p.name+":", x.Level.Users, x.Level.Sends, x.Seconds, x.Health)
			}
		}
		if a.Step.Users > 0 || a.Step.Sends > 0 {
			fmt.Fprintf(to, "    %-21s %7d users, %7.6g messages/s\n", "small steps of:", a.Step.Users, a.Step.Sends)
		}
		if a.Incomplete != "" {
			fmt.Fprintf(to, "    confirmation incomplete: %s\n", a.Incomplete)
		}
	}
}

// planned is a stage in the file for the charts.
type planned struct {
	From       float64 `json:"from_s"`
	To         float64 `json:"to_s"`
	Ramp       float64 `json:"ramp_s"`
	Name       string  `json:"name"`
	Phase      string  `json:"phase"`
	Row        int     `json:"row"`
	Users      int     `json:"users"`
	Active     int     `json:"active"`
	Senders    int     `json:"senders"`
	Sends      float64 `json:"sends"`
	PairCalls  int     `json:"pair_calls"`
	GroupRooms int     `json:"group_rooms"`
	Added      bool    `json:"added"` // by the search: it is no row of the plan
}

func writeStages(file string, w search.Way) error {
	list := []planned{}
	for i, s := range w.Timeline() {
		r, l := w.Ran[i], s.Level
		list = append(list, planned{
			From: r.From.Seconds(), To: r.To.Seconds(), Ramp: s.Ramp.Seconds(), Name: s.Name, Phase: string(s.Phase), Row: s.Row,
			Users: l.Users, Active: l.Crowd(), Senders: l.Senders, Sends: l.Sends, PairCalls: l.PairCalls, GroupRooms: l.GroupRooms,
			Added: s.Phase != plan.NoPhase && s.Row == 0,
		})
	}
	text, err := json.MarshalIndent(list, "", "  ")
	if err != nil {
		return fmt.Errorf("the stages: %w", err)
	}
	if err := os.WriteFile(file, append(text, '\n'), 0o644); err != nil { //nolint:gosec // it is no secret
		return fmt.Errorf("the stages: %w", err)
	}
	return nil
}
