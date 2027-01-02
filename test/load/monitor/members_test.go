package monitor

import (
	"maps"
	"testing"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/prom"
)

func point(v float64, labels ...string) prom.Series {
	l := prom.Labels{}
	for i := 0; i+1 < len(labels); i += 2 {
		l[labels[i]] = labels[i+1]
	}
	return prom.Series{Labels: l, Point: prom.Point{Value: v}}
}

func TestMembers(t *testing.T) {
	for name, x := range map[string]struct {
		servers, containers []prom.Series
		want                map[string]Members
	}{
		"nothing is known": {nil, []prom.Series{point(1, "host", "a", "service", "chat")}, nil},
		"on AWS": {
			[]prom.Series{
				point(1, "job", "services", "service", "chat", "host", "app-1", "cluster", "app"),
				point(0, "job", "services", "service", "chat", "host", "app-2", "cluster", "app"),
				point(1, "job", "services", "service", "chat", "host", "app-3", "cluster", "app"), // but its container is ill
				point(1, "job", "zookeeper", "service", "zookeeper", "host", "k-1", "cluster", "kafka"),
				point(1, "job", "bookie", "host", "b-1", "cluster", "bookie"), point(0, "job", "bookie", "service", "bookie", "host", "b-2", "cluster", "bookie"),
				point(0, "job", "kafka", "service", "kafka", "host", "k-1", "cluster", "kafka"),
				point(1, "job", "monitor", "service", "redis", "server", "r:6379", "instance", "127.0.0.1:7072"),
			},
			[]prom.Series{
				point(1, "service", "chat", "host", "app-1", "cluster", "app", "role", "app"), point(0, "service", "chat", "host", "app-3", "cluster", "app", "role", "app"),
				point(1, "service", "bookie", "host", "c-1", "cluster", "bookie", "role", "bookie"),
			},
			map[string]Members{"chat": {1, 3}, "bookie": {1, 2}, "zookeeper": {1, 1}, "kafka": {0, 1}, "redis": {1, 1}},
		},
		"on a laptop": {
			[]prom.Series{
				point(1, "job", "services", "service", "chat", "instance", "chat-1:9100"), point(1, "job", "services", "service", "chat", "instance", "chat-2:9100"),
				point(1, "job", "gateway", "service", "gateway", "instance", "gateway:9901"),
			},
			[]prom.Series{
				point(1, "service", "chat-1", "host", "docker", "cluster", "local"), point(-1, "service", "chat-2", "host", "docker", "cluster", "local"),
				point(0, "service", "kafka", "host", "docker", "cluster", "local"),
				point(1, "service", "bookie-1", "host", "docker", "cluster", "local"), point(0, "service", "bookie-2", "host", "docker", "cluster", "local"), point(1, "service", "bridge-1", "host", "docker", "cluster", "local"),
				point(0, "service", "kafka-init", "host", "docker", "cluster", "local"), point(1, "service", "grafana", "host", "docker", "cluster", "local"),
			},
			map[string]Members{"chat": {1, 2}, "gateway": {1, 1}, "kafka": {0, 1}, "bookie": {1, 2}},
		},
	} {
		if got := members(x.servers, x.containers); !maps.Equal(got, x.want) {
			t.Errorf("%s: %v", name, got)
		}
	}
}

// An old answer must not allow a restart.
func TestWhoAnswersIsForgottenWithoutPrometheus(t *testing.T) {
	b := &backend{values: map[string]string{serversExpr: `{"metric":{"job":"services","service":"chat","host":"app-1"},"value":[1,"1"]}`}}
	m := newMonitor(t, b, t.TempDir())
	m.look(t.Context(), time.Now())
	if up := m.State().Up; !maps.Equal(up, map[string]Members{"chat": {1, 1}}) {
		t.Errorf("up: %v", up)
	}
	b.set(func() { b.down = true })
	m.look(t.Context(), time.Now())
	if up := m.State().Up; up != nil {
		t.Errorf("up: %v", up)
	}
}

func TestKind(t *testing.T) {
	for in, want := range map[string]string{"chat-2": "chat", "chat-12": "chat", "chat": "chat", "kafka-init": "kafka-init", "s3": "s3", "x-": "x-", "": ""} {
		if got := Kind(in); got != want {
			t.Errorf("%q is %q", in, got)
		}
	}
}
