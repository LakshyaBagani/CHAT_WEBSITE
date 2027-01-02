// Package site reads where the parts of a test are: the backend, the workers
// and the machines that are watched.
package site

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"net/url"
	"os"
	"regexp"
	"slices"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/calls"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
)

// Site is the file run.json. It holds no secrets: those come from the
// environment.
type Site struct {
	RunID   string       `json:"run_id"`
	Profile string       `json:"profile"`
	Options plan.Options `json:"options"`
	// KeepHistory: messages stay for 30 days, and not only until all devices of the
	// people have them.
	KeepHistory bool `json:"keep_history,omitempty"`
	// Placement is where all machines are, if they must be in one zone.
	Placement *Placement `json:"placement,omitempty"`

	Gateways []string `json:"gateways"`
	OTP      []string `json:"otp"` // admin pages of the User service
	Admin    Admin    `json:"admin"`
	Workers  []Worker `json:"workers"`
	Agents   []Agent  `json:"agents"`
	Monitor  string   `json:"monitor,omitempty"`
	// Prometheus has the numbers of all programs, also those of the agents and of
	// the monitor.
	Prometheus string `json:"prometheus,omitempty"`

	Calls             calls.Options `json:"calls"`
	AccountsPerSecond float64       `json:"accounts_per_second"` // of all workers together
	CatchUpPerSecond  float64       `json:"catch_up_per_second"`
	Caps              Caps          `json:"caps,omitzero"`
	Repair            *Repair       `json:"repair,omitempty"` // nil: nothing is repaired
}

// SingleAZ is the only mode of a Placement.
const SingleAZ = "single_az"

// Placement is the one zone of all machines. The id names the same place in every
// account of AWS; the name does not.
type Placement struct {
	Mode   string `json:"mode"`
	Zone   string `json:"zone"`
	ZoneID string `json:"zone_id"`
}

// Repair says how programs of the backend may be started again on AWS, with
// Systems Manager. Everything that is not named here is refused.
type Repair struct {
	Region string `json:"region"`
	Tag    string `json:"tag"` // the run_id that a machine must have
	// Documents are the only two things that can be done: name and version.
	Documents map[string]Document `json:"documents"` // diagnose, restart
	// Services are those of a cluster that may be started again.
	Services map[string][]string `json:"services"`
}

// Document is one of Systems Manager.
type Document struct {
	Name    string `json:"name"`
	Version string `json:"version"`
}

// Caps are what the parts of the test can take at most. They are settings, or
// were measured before the run. Zero: not known.
type Caps struct {
	ServerUsers int     `json:"server_users,omitempty"` // connections of one Connection server
	WorkerUsers int     `json:"worker_users,omitempty"` // phones of one worker that writes
	WorkerSends float64 `json:"worker_sends,omitempty"` // messages a second of one worker that writes
	WorkerCalls int     `json:"worker_calls,omitempty"` // people in calls of one worker that calls
	// CatchUpCopies is how many waiting copies a second people have got who came
	// back, in a measurement before the run.
	CatchUpCopies float64 `json:"catch_up_copies,omitempty"`
	// Budget is the file with the prices of this run, for the package budget.
	Budget string `json:"budget,omitempty"`
}

// Admin are the pages with metrics. A service can have several servers.
type Admin struct {
	Chat         []string `json:"chat"`
	Connection   []string `json:"connection"`
	User         []string `json:"user"`
	Group        []string `json:"group"`
	Presence     []string `json:"presence"`
	Media        []string `json:"media"`
	Notification []string `json:"notification"`
	Call         []string `json:"call"`
	Gateway      []string `json:"gateway"`
	LiveKit      []string `json:"livekit"`
	Coturn       []string `json:"coturn"`
	Bookie       []string `json:"bookie"`
	Kafka        []string `json:"kafka"`
	Redis        []Store  `json:"redis"`
	Postgres     []Store  `json:"postgres"`
}

// Store is a database that is asked in its own language.
type Store struct {
	Addr string `json:"addr"`
	TLS  bool   `json:"tls,omitempty"`
	User string `json:"user,omitempty"`
	Name string `json:"name,omitempty"` // of the database
}

// Roles of workers.
const (
	Chat  = "chat"
	Media = "media"
)

// Worker is one program that plays users.
type Worker struct {
	ID   string `json:"id"`
	URL  string `json:"url"`
	Role string `json:"role"`
}

// Agent is one machine that reports its logs and its load.
type Agent struct {
	Host    string `json:"host"`
	Role    string `json:"role"`
	Cluster string `json:"cluster"`
	URL     string `json:"url"`
	ZoneID  string `json:"zone_id,omitempty"` // only with a Placement
}

var safeName = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,60}$`)

// Load reads and checks a file.
func Load(ctx context.Context, path string) (*Site, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("site: %w", err)
	}
	s := &Site{AccountsPerSecond: 50, CatchUpPerSecond: 200}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	if err := d.Decode(s); err != nil {
		return nil, fmt.Errorf("site: %w", err)
	}
	return s, s.Check(ctx)
}

// Check refuses a site that is not complete, or that is not our own. Load must
// never reach a stranger, so all addresses must be private.
func (s *Site) Check(ctx context.Context) error {
	var problems []error
	if !safeName.MatchString(s.RunID) {
		problems = append(problems, errors.New("run_id must be a short name in small letters"))
	}
	if len(s.Gateways) == 0 || len(s.OTP) == 0 {
		problems = append(problems, errors.New("gateways and otp must have at least one address"))
	}
	if len(s.Workers) == 0 {
		problems = append(problems, errors.New("there are no workers"))
	}
	if s.AccountsPerSecond <= 0 || s.CatchUpPerSecond <= 0 {
		problems = append(problems, errors.New("accounts_per_second and catch_up_per_second must be above 0"))
	}
	for _, w := range s.Workers {
		if w.Role != Chat && w.Role != Media {
			problems = append(problems, fmt.Errorf("worker %s has the role %q", w.ID, w.Role))
		}
	}
	problems = append(problems, s.inPlace())
	for _, address := range s.addresses() {
		if err := Private(ctx, address); err != nil {
			problems = append(problems, err)
		}
	}
	if err := errors.Join(problems...); err != nil {
		return fmt.Errorf("site: %w", err)
	}
	return nil
}

// inPlace refuses machines that are not in the zone of the placement, and one that is
// there twice.
func (s *Site) inPlace() error {
	p := s.Placement
	if p == nil {
		return nil
	}
	if p.Mode != SingleAZ || p.Zone == "" || p.ZoneID == "" {
		return fmt.Errorf("placement must have the mode %s, a zone and its id", SingleAZ)
	}
	var problems []error
	hosts, urls := map[string]bool{}, map[string]bool{}
	for _, a := range s.Agents {
		if a.ZoneID != p.ZoneID {
			problems = append(problems, fmt.Errorf("the machine %s is in the zone %q and not in %s", a.Host, a.ZoneID, p.ZoneID))
		}
		if hosts[a.Host] || urls[a.URL] {
			problems = append(problems, fmt.Errorf("the machine %s, %s is there twice", a.Host, a.URL))
		}
		hosts[a.Host], urls[a.URL] = true, true
	}
	for _, w := range s.Workers {
		if !hosts[w.ID] {
			problems = append(problems, fmt.Errorf("nobody says in which zone the worker %s is", w.ID))
		}
	}
	return errors.Join(problems...)
}

func (s *Site) addresses() []string {
	a := s.Admin
	all := slices.Concat(s.Gateways, s.OTP, a.Chat, a.Connection, a.User, a.Group, a.Presence, a.Media, a.Notification, a.Call, a.Gateway, a.LiveKit, a.Coturn, a.Bookie, a.Kafka)
	for _, w := range s.Workers {
		all = append(all, w.URL)
	}
	for _, x := range s.Agents {
		all = append(all, x.URL)
	}
	for _, x := range slices.Concat(a.Redis, a.Postgres) {
		all = append(all, "tcp://"+x.Addr)
	}
	for _, x := range []string{s.Monitor, s.Prometheus} {
		if x != "" {
			all = append(all, x)
		}
	}
	return all
}

// Private refuses an address that is not in a private network or on this
// machine.
func Private(ctx context.Context, address string) error {
	u, err := url.Parse(address)
	if err != nil || u.Hostname() == "" {
		return fmt.Errorf("%q is not an address", address)
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	ips, err := net.DefaultResolver.LookupNetIP(ctx, "ip", u.Hostname())
	if err != nil || len(ips) == 0 {
		return fmt.Errorf("%s cannot be found", u.Hostname())
	}
	for _, ip := range ips {
		if ip = ip.Unmap(); !ip.IsLoopback() && !ip.IsPrivate() {
			return fmt.Errorf("%s is a public address: load is only sent to private ones", netip.Addr(ip))
		}
	}
	return nil
}

// Count is how many workers have a role.
func (s *Site) Count(role string) (n int) {
	for _, w := range s.Workers {
		if w.Role == role {
			n++
		}
	}
	return n
}

// Ordered lists the workers as the fleet numbers them: those for calls last.
func (s *Site) Ordered() []Worker {
	list := slices.Clone(s.Workers)
	slices.SortStableFunc(list, func(a, b Worker) int {
		rank := func(w Worker) int {
			if w.Role == Media {
				return 1
			}
			return 0
		}
		return rank(a) - rank(b)
	})
	return list
}
