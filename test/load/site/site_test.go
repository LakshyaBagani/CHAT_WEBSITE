package site

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const good = `{
	"run_id": "local-1", "profile": "small", "storage_mode": "split", "options": {"break": true, "seed": 3},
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
	if w := s.Ordered(); w[0].ID != "c" || w[1].ID != "m" || s.Count(Media) != 1 || !s.Options.Break || s.StorageMode != "split" || s.CatchUpPerSecond != 200 ||
		s.Caps != (Caps{ServerUsers: 30000, WorkerSends: 900, CatchUpCopies: 5000, Budget: "prices.json"}) {
		t.Errorf("%+v", s)
	}
	for name, c := range map[string]struct{ old, new, want string }{
		"a public gateway":  {"http://127.0.0.1:18080", "http://93.184.215.14", "public address"},
		"a public database": {"172.16.0.9:6379", "8.8.8.8:6379", "public address"},
		"no gateway":        {`"gateways": ["http://127.0.0.1:18080"]`, `"gateways": []`, "at least one"},
		"a bad name":        {"local-1", "../x", "run_id"},
		"a wrong role":      {`"role": "chat"`, `"role": "boss"`, "boss"},
		"a wrong mode":      {`"split"`, `"jurnal"`, "jurnal"},
		"a typo":            {`"profile"`, `"profil"`, "profil"},
		"not an address":    {"http://localhost:19106", "localhost", "not an address"},
	} {
		if _, err := load(strings.Replace(good, c.old, c.new, 1)); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: %v", name, err)
		}
	}
}
