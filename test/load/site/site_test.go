package site

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const good = `{
	"run_id": "local-1", "profile": "small", "keep_history": true, "options": {"break": true, "seed": 3},
	"gateways": ["http://127.0.0.1:18080"], "otp": ["http://localhost:19106"],
	"admin": {"chat": ["http://10.0.1.5:8081"], "redis": [{"addr": "172.16.0.9:6379", "tls": true}]},
	"workers": [{"id": "m", "url": "http://192.168.1.4:7070", "role": "media"}, {"id": "c", "url": "http://127.0.0.1:7071", "role": "chat"}],
	"calls": {"relay": "one", "video": true},
	"caps": {"server_users": 30000, "worker_sends": 900, "catch_up_copies": 5000, "budget": "prices.json"}
}`

func TestLoad(t *testing.T) {
	load := func(text string) (*Site, error) {
		path := filepath.Join(t.TempDir(), "run.json")
		if err := os.WriteFile(path, []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
		return Load(t.Context(), path)
	}
	s, err := load(good)
	if err != nil {
		t.Fatal(err)
	}
	if w := s.Ordered(); w[0].ID != "c" || w[1].ID != "m" || s.Count(Media) != 1 || !s.Options.Break || !s.KeepHistory || s.CatchUpPerSecond != 200 ||
		s.Caps != (Caps{ServerUsers: 30000, WorkerSends: 900, CatchUpCopies: 5000, Budget: "prices.json"}) {
		t.Errorf("%+v", s)
	}
	for name, c := range map[string]struct{ old, new, want string }{
		"a public gateway":        {"http://127.0.0.1:18080", "http://93.184.215.14", "public address"},
		"a public database":       {"172.16.0.9:6379", "8.8.8.8:6379", "public address"},
		"no gateway":              {`"gateways": ["http://127.0.0.1:18080"]`, `"gateways": []`, "at least one"},
		"a bad name":              {"local-1", "../x", "run_id"},
		"a wrong role":            {`"role": "chat"`, `"role": "boss"`, "boss"},
		"another store":           {`"chat": ["http://10.0.1.5:8081"]`, `"cassandra": ["http://10.0.1.61:7072"]`, "cassandra"},
		"a mode of another store": {`"keep_history": true`, `"storage_mode": "journal"`, "storage_mode"},
		"a typo":                  {`"profile"`, `"profil"`, "profil"},
		"not an address":          {"http://localhost:19106", "localhost", "not an address"},
	} {
		if _, err := load(strings.Replace(good, c.old, c.new, 1)); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestBookKeeper(t *testing.T) {
	s := &Site{
		RunID: "r1", AccountsPerSecond: 1, CatchUpPerSecond: 1,
		Gateways: []string{"http://10.0.1.11:8080"}, OTP: []string{"http://10.0.1.11:9106"},
		Workers: []Worker{{ID: "w", URL: "http://10.0.2.50:7070", Role: Chat}},
		Admin:   Admin{Bookie: []string{"http://10.0.1.61:8000"}},
	}
	if err := s.Check(t.Context()); err != nil {
		t.Error(err)
	}
	s.Admin.Bookie = []string{"http://93.184.215.14:8000"}
	if err := s.Check(t.Context()); err == nil || !strings.Contains(err.Error(), "public address") {
		t.Error("a public bookie:", err)
	}
}

func TestPlacement(t *testing.T) {
	site := func() *Site {
		return &Site{
			RunID: "r1", AccountsPerSecond: 1, CatchUpPerSecond: 1,
			Gateways: []string{"http://10.0.1.11:8080"}, OTP: []string{"http://10.0.1.11:9106"},
			Placement: &Placement{Mode: SingleAZ, Zone: "fixture", ZoneID: "fixture-A"},
			Workers:   []Worker{{ID: "w", URL: "http://10.0.2.50:7070", Role: Chat}},
			Agents: []Agent{
				{Host: "a", URL: "http://10.0.1.11:7071", ZoneID: "fixture-A"},
				{Host: "w", URL: "http://10.0.2.50:7071", ZoneID: "fixture-A"},
			},
		}
	}
	for name, c := range map[string]struct {
		change func(s *Site)
		want   string // "": it is right
	}{
		"all in one zone":           {func(*Site) {}, ""},
		"it does not matter where":  {func(s *Site) { s.Placement, s.Agents[1].ZoneID = nil, "" }, ""},
		"another mode":              {func(s *Site) { s.Placement.Mode = "multi_az" }, "single_az"},
		"no id":                     {func(s *Site) { s.Placement.ZoneID = "" }, "its id"},
		"a worker in another zone":  {func(s *Site) { s.Agents[1].ZoneID = "fixture-B" }, "fixture-B"},
		"nobody knows where one is": {func(s *Site) { s.Agents[0].ZoneID = "" }, `the zone ""`},
		"a name twice":              {func(s *Site) { s.Agents[1].Host = "a" }, "twice"},
		"an address twice":          {func(s *Site) { s.Agents[1].URL = s.Agents[0].URL }, "twice"},
		"a worker nobody watches":   {func(s *Site) { s.Workers[0].ID = "v" }, "the worker v"},
		"a public address":          {func(s *Site) { s.Workers[0].URL = "http://93.184.215.14:7070" }, "public address"},
	} {
		s := site()
		c.change(s)
		err := s.Check(t.Context())
		if (err == nil) != (c.want == "") || err != nil && !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: %v", name, err)
		}
	}
}
