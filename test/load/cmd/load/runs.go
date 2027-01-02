package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/audit"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/budget"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/control"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/gate"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/logs"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/monitor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/repair"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/report"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/site"
)

// errVerdict makes the program end with an error when the run was not good.
var errVerdict = errors.New("the run is not good")

// saveIn is the time for all after the load: the last answers, everybody who was
// away, the evidence, the audit, the report and the copies.
const saveIn = time.Hour

func runPlan(ctx context.Context, args []string) error {
	config, out, pause, mend, folder, unwatched := "run.json", "runs", "", "", "", false
	extra := time.Duration(-1)
	o := control.Options{Limits: gate.Goals, Seed: rand.Uint64(), Version: version(), Log: logger()}
	read := func(s *site.Site) error {
		return options("run", args, func(f *flag.FlagSet) {
			f.StringVar(&config, "config", config, "the file with all addresses")
			f.StringVar(&out, "out", out, "folder in which the run gets its own")
			planFlags(f, &s.Profile, &s.Options)
			f.BoolVar(&o.GoOn, "go-on", false, "until the backend has failed for good; all other problems are only noted")
			f.Func("expires", "when all machines are deleted, like 2006-01-02T15:04:05Z; the load ends an hour before, so that all can be saved", func(s string) error {
				at, err := time.Parse(time.RFC3339, s)
				o.End = at.Add(-saveIn)
				return err
			})
			f.BoolVar(&unwatched, "unwatched", false, "without a monitor; for a laptop")
			f.StringVar(&pause, "pause-command", "", "shell command that pauses the master of a Chat shard for a while")
			f.StringVar(&mend, "repair-command", "", "on a laptop: shell command that starts a program again; it gets diagnose or restart, the program and a token")
			f.DurationVar(&extra, "extra", extra, "a plan that looks for limits: how much longer than the plan the load may last, for small steps, repairs and long holds; negative: all that was approved, or what is usual for the plan")
			f.StringVar(&folder, "resume", "", "go on with the run in this `folder`, whose controller has crashed; its plan and its end stay as they were")
			f.Uint64Var(&o.Seed, "traffic-seed", o.Seed, "who writes to whom; default: random")
			f.Float64Var(&s.AccountsPerSecond, "accounts", s.AccountsPerSecond, "how many accounts are made in a second")
		})
	}
	// Twice: the first time to find the file, and then to change what it says.
	if err := read(&site.Site{}); err != nil {
		return err
	}
	s, err := site.Load(ctx, config)
	if err != nil {
		return err
	}
	if err := read(s); err != nil {
		return err
	}
	findSteps(s.Profile, &s.Options)
	if o.Token, err = token(); err != nil {
		return err
	}
	switch {
	case unwatched:
	case s.Monitor == "":
		return errors.New("the config file has no monitor; without one, say -unwatched")
	default:
		o.Watch = monitor.NewClient(s.Monitor, o.Token)
	}
	if s.Options.Pause != (pause != "") {
		return errors.New("-pause and -pause-command belong together")
	}
	if pause != "" {
		o.Pause = func(ctx context.Context) error {
			return exec.CommandContext(ctx, "sh", "-c", pause).Run() //nolint:gosec // the operator's own command
		}
	}
	var prices *budget.Prices
	if s.Caps.Budget != "" {
		if prices, err = budget.Load(s.Caps.Budget); err != nil {
			return err
		}
		o.Money = prices
	}
	if o.Extra, err = extraFor(s, prices, extra); err != nil {
		return err
	}
	if err := repairs(ctx, &o, s, mend, folder != ""); err != nil {
		return err
	}
	if c, ok := o.Operator.(interface{ Close() }); ok {
		defer c.Close() // waits for the last command
	}
	o.Site, o.Dir = s, filepath.Join(out, s.RunID+time.Now().UTC().Format("-0102T150405"))
	begin := control.Run
	if folder != "" {
		o.Dir, begin = folder, control.Resume
	}
	r, err := begin(ctx, o)
	if err != nil {
		return err
	}
	fmt.Printf("%s %s\n", r.Verdict, o.Dir)
	for _, why := range r.Why {
		fmt.Println("-", why)
	}
	if g := r.Goal; g != nil {
		fmt.Printf("goal: %s %s\n", g.Verdict, g.Why)
	}
	if r.Verdict != audit.Pass {
		return errVerdict
	}
	return nil
}

// extraFor is how much longer than the plan the load may last. asked is negative
// if nobody has said it.
func extraFor(s *site.Site, prices *budget.Prices, asked time.Duration) (time.Duration, error) {
	t, err := plan.New(s.Profile, s.Options)
	if err != nil {
		return 0, err
	}
	if !slices.ContainsFunc(t, func(x plan.Stage) bool { return x.Phase != plan.NoPhase }) {
		if asked > 0 {
			return 0, fmt.Errorf("-extra is only for plans that look for limits, and %s does not", s.Profile)
		}
		return 0, nil
	}
	if prices == nil {
		if s.Repair != nil {
			return 0, errors.New("the config file belongs to AWS, but it names no budget: nobody has approved the money and the time")
		}
		if asked < 0 {
			asked = usualExtra(t)
		}
		return asked, nil
	}
	approved := prices.Extra()
	if asked > approved {
		return 0, fmt.Errorf("-extra is %v, but only %v are approved", asked, approved)
	}
	if asked < 0 {
		asked = approved
	}
	return asked, nil
}

// onLaptop are the programs of deploy/compose.yaml that may be started again. There are
// several bookies and bridges, so one of them can be away. The command itself decides
// too.
var onLaptop = []string{
	"chat-1", "chat-2", "chat-3", "connection-1", "connection-2", "user", "group", "presence", "media", "call", "notification", "gateway",
	"bookie-1", "bookie-2", "bookie-3", "bookie-4", "bridge-1", "bridge-2", "bridge-3",
}

// repairs says who starts programs of the backend again. Without the site and
// without a command, nobody does. A run that goes on must come to its end in order,
// so there a machine that does not listen is only noted.
func repairs(ctx context.Context, o *control.Options, s *site.Site, command string, goesOn bool) error {
	switch {
	case command != "" && s.Repair != nil:
		return errors.New("-repair-command is for a laptop, and the config file has its own way to repair")
	case command != "":
		o.Operator, o.OperatorName = repair.NewShell(command, onLaptop), "command"
		o.Breakable = map[string]repair.Target{}
		for _, program := range onLaptop {
			if kind := monitor.Kind(program); o.Breakable[kind].Service == "" {
				o.Breakable[kind] = repair.Target{Host: monitor.Laptop, Service: program}
			}
		}
	case s.Repair != nil:
		operator, err := repair.NewSSM(ctx, s)
		if err != nil && (operator == nil || !goesOn) {
			return err
		}
		if err != nil {
			o.Log.Warn("not every program can be started again from here on", "why", err)
		}
		o.Operator, o.OperatorName, o.Breakable = operator, "ssm", map[string]repair.Target{}
		for _, a := range s.Agents {
			for _, program := range s.Repair.Services[a.Cluster] {
				if o.Breakable[program].Service == "" { // the first machine that has it
					o.Breakable[program] = repair.Target{Host: a.Host, Service: program}
				}
			}
		}
	}
	return nil
}

// newest is the last run in a folder of runs.
func newest(dir string) (string, error) {
	list, err := filepath.Glob(filepath.Join(dir, "*", control.ManifestFile))
	if err != nil || len(list) == 0 {
		return "", fmt.Errorf("there is no run in %s", dir)
	}
	latest := slices.MaxFunc(list, func(a, b string) int {
		x, errX := os.Stat(a)
		y, errY := os.Stat(b)
		if errX != nil || errY != nil {
			return 0
		}
		return x.ModTime().Compare(y.ModTime())
	})
	return filepath.Dir(latest), nil
}

func auditAgain(ctx context.Context, args []string) error {
	run, runs, config := "", "runs", ""
	err := options("audit", args, func(f *flag.FlagSet) {
		f.StringVar(&run, "run", run, "folder of the run; default: the newest one in -out")
		f.StringVar(&runs, "out", runs, "folder with all runs")
		f.StringVar(&config, "fetch", config, "config file: first get the evidence from the workers, after a crash of the controller")
	})
	if err != nil {
		return err
	}
	if run == "" {
		if run, err = newest(runs); err != nil {
			return err
		}
	}
	var r *audit.Report
	if config == "" {
		r, err = control.Audit(run)
	} else {
		r, err = rescue(ctx, config, run)
	}
	if err != nil {
		return err
	}
	raw, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return err
	}
	fmt.Println(string(raw))
	if err := os.WriteFile(filepath.Join(run, "audit.json"), append(raw, '\n'), 0o600); err != nil {
		return err
	}
	if r.Verdict != audit.Pass {
		return errVerdict
	}
	return nil
}

// rescue ends a run without its controller. The run then has a result, also when
// nothing can be had from the workers.
func rescue(ctx context.Context, config, run string) (*audit.Report, error) {
	secret, err := token()
	if err != nil {
		return nil, err
	}
	s, err := site.Load(ctx, config)
	if err != nil {
		return nil, err
	}
	r, err := control.Rescue(ctx, s, secret, run)
	if err != nil {
		return nil, err
	}
	for _, why := range r.Why {
		fmt.Fprintln(os.Stderr, "-", why)
	}
	if r.Audit == nil {
		return nil, errVerdict
	}
	return r.Audit, nil
}

func searchLogs(ctx context.Context, args []string) error {
	dir, run, stage, from, to := "monitor", "", "", "", ""
	hosts, clusters, services, level, text, not := "", "", "", "", "", ""
	raw, kinds, most := false, false, 0
	err := options("logs", args, func(f *flag.FlagSet) {
		f.StringVar(&dir, "in", dir, "folder of the monitor")
		f.StringVar(&run, "run", run, "folder of a run: times can then be since its start, like 12m30s")
		f.StringVar(&stage, "stage", stage, "only the time of this stage; needs -run")
		f.StringVar(&from, "from", from, "first time, like 2026-12-26T10:00:00Z")
		f.StringVar(&to, "to", to, "last time")
		f.StringVar(&hosts, "host", hosts, "machines, with commas")
		f.StringVar(&clusters, "cluster", clusters, "clusters, with commas")
		f.StringVar(&services, "service", services, "services, with commas")
		f.StringVar(&level, "level", level, "this level or worse: debug, info, warn, error")
		f.StringVar(&text, "text", text, "regular expression for the line")
		f.StringVar(&not, "not", not, "regular expression for lines that are not wanted")
		f.BoolVar(&raw, "json", raw, "print JSON")
		f.BoolVar(&kinds, "kinds", kinds, "count lines that say the same")
		f.IntVar(&most, "most", most, "end after so many lines")
	})
	if err != nil {
		return err
	}
	q := logs.Query{Hosts: split(hosts), Clusters: split(clusters), Services: split(services), Level: logs.Level(level)}
	if level != "" && !q.Level.Known() {
		return fmt.Errorf("%q is not a level", level)
	}
	if text != "" {
		if q.Text, err = regexp.Compile(text); err != nil {
			return err
		}
	}
	if not != "" {
		if q.Not, err = regexp.Compile(not); err != nil {
			return err
		}
	}
	if q.From, q.To, err = period(run, stage, from, to); err != nil {
		return err
	}
	counts, n := map[string]int{}, 0
	for e, err := range logs.Search(ctx, filepath.Join(dir, "logs"), q) {
		if err != nil {
			fmt.Fprintln(os.Stderr, "load:", err)
			continue
		}
		n++
		switch {
		case kinds:
			counts[fmt.Sprintf("%-5s %s: %s", e.Level, e.Service, e.Kind())]++
			continue
		case raw:
			line, err := json.Marshal(e)
			if err != nil {
				return err
			}
			fmt.Println(string(line))
		default:
			fmt.Println(e)
		}
		if n == most {
			return nil
		}
	}
	list := make([]string, 0, len(counts))
	for k := range counts {
		list = append(list, k)
	}
	slices.SortFunc(list, func(a, b string) int { return counts[b] - counts[a] })
	for _, k := range list {
		fmt.Printf("%7d %s\n", counts[k], k)
	}
	return nil
}

func split(list string) []string {
	if list == "" {
		return nil
	}
	return strings.Split(list, ",")
}

// period reads times, which can be since the start of a run.
func period(run, stage, from, to string) (a, b time.Time, err error) {
	var start time.Time
	if run != "" {
		raw, err := os.ReadFile(filepath.Join(run, control.ManifestFile))
		if err != nil {
			return a, b, err
		}
		var m control.Manifest
		if err := json.Unmarshal(raw, &m); err != nil {
			return a, b, err
		}
		start = m.Start
	}
	read := func(text string) (time.Time, error) {
		if text == "" {
			return time.Time{}, nil
		}
		if d, err := time.ParseDuration(text); err == nil {
			if start.IsZero() {
				return time.Time{}, errors.New("a time since the start needs -run")
			}
			return start.Add(d), nil
		}
		return time.Parse(time.RFC3339, text)
	}
	if a, err = read(from); err != nil {
		return a, b, err
	}
	if b, err = read(to); err != nil || stage == "" {
		return a, b, err
	}
	if start.IsZero() {
		return a, b, errors.New("-stage needs -run")
	}
	first, last, err := report.Period(run, stage)
	return start.Add(first), start.Add(last), err
}

func writeReport(ctx context.Context, args []string) error {
	run, runs, watched, dir := "", "runs", "monitor", ""
	err := options("report", args, func(f *flag.FlagSet) {
		f.StringVar(&run, "run", run, "folder of the run; default: the newest one in -out")
		f.StringVar(&runs, "out", runs, "folder with all runs")
		f.StringVar(&watched, "monitor", watched, "folder of the monitor, which must have ended; empty without one")
		f.StringVar(&dir, "close", dir, "write "+report.ExportFile+" into this folder: everything is complete and can be copied")
	})
	if err != nil {
		return err
	}
	if run == "" {
		if run, err = newest(runs); err != nil {
			return err
		}
	}
	r, err := report.Make(run, watched)
	if err != nil {
		return err
	}
	raw, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return err
	}
	text := r.Markdown()
	if err := errors.Join(os.WriteFile(filepath.Join(run, "report.json"), append(raw, '\n'), 0o600), os.WriteFile(filepath.Join(run, "report.md"), []byte(text), 0o600)); err != nil {
		return err
	}
	fmt.Println(text)
	if err := r.WriteStages(run); err != nil {
		return err
	}
	if dir != "" && ctx.Err() == nil {
		return report.WriteExport(dir, r, run, watched)
	}
	return ctx.Err()
}
