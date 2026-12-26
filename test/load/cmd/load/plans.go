package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/fleet"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
)

// planFlags choose a plan. They change what the config file says.
func planFlags(f *flag.FlagSet, profile *string, o *plan.Options) {
	f.StringVar(profile, "profile", *profile, "one of "+strings.Join(plan.Profiles, ", "))
	f.BoolVar(&o.Stretch, "stretch", o.Stretch, "climb: even more messages at 150,000 users")
	f.BoolVar(&o.Skew, "skew", o.Skew, "core and climb: a few users and groups get most of the traffic")
	f.BoolVar(&o.Reconnect, "reconnect", o.Reconnect, "core and climb: 10,000 phones lose their connection at once")
	f.BoolVar(&o.Pause, "pause", o.Pause, "core and climb: a Chat master is paused; needs -pause-command")
	f.BoolVar(&o.Break, "break", o.Break, "sudden random waves that grow until something fails")
	f.IntVar(&o.Seed, "seed", o.Seed, "of the waves; the same seed gives the same waves")
}

func dryRun(_ context.Context, args []string) error {
	profile, o := plan.Small, plan.Options{}
	chats, medias := 1, 1
	err := options("dry-run", args, func(f *flag.FlagSet) {
		planFlags(f, &profile, &o)
		f.IntVar(&chats, "workers", chats, "workers that write")
		f.IntVar(&medias, "media-workers", medias, "workers that call")
	})
	if err != nil {
		return err
	}
	t, err := plan.New(profile, o)
	if err != nil {
		return err
	}
	shape := fleet.ShapeFor(t, uint64(o.Seed), chats, medias)
	if err := shape.Check(); err != nil {
		return err
	}
	out := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', tabwriter.AlignRight)
	fmt.Fprintln(out, "from\tto\tusers\twriters\tmessages/s\tcalls\tgroup calls\tmessages\tstage\t")
	var at time.Duration
	before := t[0].Level
	clock := func(d time.Duration) string {
		return fmt.Sprintf("%d:%02d:%02d", int(d.Hours()), int(d.Minutes())%60, int(d.Seconds())%60)
	}
	for _, s := range t {
		l := s.Level
		fmt.Fprintf(out, "%s\t%s\t%d\t%d\t%.4g\t%d\t%d\t%.0f\t%s\t\n", clock(at), clock(at+s.Length()), l.Users, l.Senders, l.Sends, l.PairCalls, l.GroupRooms, s.Sent(before, s.Length()), s.Name)
		at += s.Length()
		before = l
	}
	if err := out.Flush(); err != nil {
		return err
	}
	peak := t.Peak()
	fmt.Printf("\n%s: %.0f messages in %s, up to %d users and %.4g messages a second.\n", profile, t.Messages(), clock(t.Length()), peak.Users, peak.Sends)
	fmt.Printf("%d accounts and %d groups for %d workers.\n", shape.Accounts(), shape.Groups(), shape.Workers())
	return nil
}
