package control

import (
	"errors"
	"fmt"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/fleet"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/site"
)

// able refuses a search with a fixed crowd that cannot show anything, because the
// crowd, its calls or the reference load do not fit into what the servers and the
// workers take. Without this the run would bring fewer users online and its result
// would be about another crowd. On AWS all of it must be known.
func able(t plan.Timeline, s *site.Site, shape fleet.Shape) error {
	if !t.Fixed() {
		return nil
	}
	var problems []error
	peak, room := t.Peak(), caps(s, shape, 1)
	check := func(what string, has, needs float64) {
		switch {
		case has == 0 && plan.Agreed(s.Profile):
			problems = append(problems, fmt.Errorf("nobody has said how many %s fit: caps in the config file", what))
		case has > 0 && has < needs:
			problems = append(problems, fmt.Errorf("only %.0f %s fit, and the plan needs %.0f", has, what, needs))
		}
	}
	use := func(each float64, n int) float64 { return each * float64(n) * (1 - reserve) }
	check("users on the Connection servers", use(float64(s.Caps.ServerUsers), len(s.Admin.Connection)), float64(peak.Users))
	check("users on the workers", use(float64(s.Caps.WorkerUsers), writers(s)), float64(peak.Users))
	check("messages a second of the workers", room.Sends, plan.ReferenceOf(t))
	check("calls on the workers", float64(room.Calls), float64(peak.PairCalls))
	if plan.Agreed(s.Profile) {
		f := plan.FleetOf(s.Profile)
		for _, x := range []struct {
			what      string
			has, want int
		}{
			{"Connection servers", len(s.Admin.Connection), f.App},
			{"Chat servers", len(s.Admin.Chat), f.App},
			{"servers of the other services", len(s.Admin.User), f.App},
			{"bookies", len(s.Admin.Bookie), f.Bookies},
			{"Kafka servers", len(s.Admin.Kafka), f.Kafka},
			{"LiveKit servers", len(s.Admin.LiveKit), f.Calls},
			{"workers that write and call", s.Count(site.Media), f.Workers},
			{"workers that only write", s.Count(site.Chat), 0},
		} {
			if x.has != x.want {
				problems = append(problems, fmt.Errorf("there are %d %s, and %s is for %d", x.has, x.what, s.Profile, x.want))
			}
		}
		if s.Caps.Budget == "" {
			problems = append(problems, errors.New("the config file names no budget: nobody has approved the money and the time"))
		}
		problems = append(problems, oneZone(s))
	}
	return errors.Join(problems...)
}

// oneZone refuses a site that does not name one zone for all machines, or that has more
// or fewer machines than the plan. That they are all in that zone is part of the check
// of the site itself.
func oneZone(s *site.Site) error {
	if s.Placement == nil {
		return fmt.Errorf("the config file has no placement, and %s is for one zone", s.Profile)
	}
	if want := plan.FleetOf(s.Profile).Machines; len(s.Agents) != want {
		return fmt.Errorf("there are %d machines, and %s is for %d", len(s.Agents), s.Profile, want)
	}
	return nil
}

// writers is how many workers have people who write. Where no worker has only these,
// those that call have them too.
func writers(s *site.Site) int {
	if n := s.Count(site.Chat); n > 0 {
		return n
	}
	return s.Count(site.Media)
}
