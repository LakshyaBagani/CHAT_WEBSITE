package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"text/tabwriter"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/offline"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/report"
)

// verify checks the plan for the goal. It ends with an error if anything that was asked
// for is not good, or has not run.
func verify(ctx context.Context, args []string) error {
	c := offline.Checker{Profile: plan.BK300}
	run, watched := "", "monitor"
	var seed int
	err := options("verify", args, func(f *flag.FlagSet) {
		f.StringVar(&c.Profile, "profile", c.Profile, "one of the plans for the goal: bk300, bk200, bk_small")
		f.IntVar(&c.Workers, "workers", 0, "workers that write and call; default: as many as the fleet has")
		f.IntVar(&seed, "seed", seed, "of the run")
		f.BoolVar(&c.Full, "full", false, "the goal itself must be shown too, by the run of -run")
		f.StringVar(&run, "run", run, "folder of a run with the full load that has ended")
		f.StringVar(&watched, "monitor", watched, "folder of its monitor")
	})
	if err != nil {
		return err
	}
	if seed < 0 {
		return errors.New("-seed cannot be negative")
	}
	c.Seed = uint64(seed)
	if c.Workers == 0 {
		c.Workers = max(plan.FleetOf(c.Profile).Workers, 1)
	}
	if run != "" {
		if c.Run, err = report.Make(run, watched); err != nil {
			return err
		}
	}
	return answer(ctx, os.Stdout, c)
}

func answer(ctx context.Context, to io.Writer, c offline.Checker) error {
	list, err := c.Check(ctx)
	if err != nil {
		return err
	}
	out := tabwriter.NewWriter(to, 0, 0, 2, ' ', 0)
	count := map[string]map[offline.State]int{}
	for _, x := range list {
		fmt.Fprintf(out, "%s\t%s\t%s\t%s\n", x.State, x.Part, x.Name, x.Found)
		kind := "offline"
		if x.Part == offline.FullScale {
			kind = x.Part
		}
		if count[kind] == nil {
			count[kind] = map[offline.State]int{}
		}
		count[kind][x.State]++
	}
	if err := out.Flush(); err != nil {
		return err
	}
	fmt.Fprintln(to)
	for _, kind := range []string{"offline", offline.FullScale} {
		n := count[kind]
		fmt.Fprintf(to, "%s, %s: %d ok, %d failed, %d not run\n", c.Profile, kind, n[offline.OK], n[offline.Failed], n[offline.NotRun])
	}
	if count[offline.FullScale][offline.NotRun] > 0 {
		fmt.Fprintln(to, "FULL SCALE: NOT RUN. Nothing here shows that the backend reaches the goal.")
	}
	return c.Verdict(list)
}
