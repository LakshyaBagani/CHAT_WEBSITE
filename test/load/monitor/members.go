package monitor

import (
	"strings"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/prom"
)

// Members are the servers of a cluster.
type Members struct {
	Up  int `json:"up"`
	All int `json:"all"`
}

const (
	// serversExpr has one value for each server: 1 if it answers.
	serversExpr = `up{job="services"} or label_replace(up{job=~"gateway|bookie|kafka|zookeeper|livekit|coturn"}, "service", "$1", "job", "(.+)")` +
		` or label_replace(redis_up, "service", "redis", "", "") or label_replace(postgres_up, "service", "postgres", "", "")`
	// containersExpr is 1 for a container that runs and that its own check does not
	// call ill or not ready. A program can answer and still not be ready.
	containersExpr = `container_running - container_unhealthy - container_starting`
)

// clusters are the programs that only their containers show on a laptop, where
// Prometheus does not ask them.
var clusters = map[string]bool{"bookie": true, "kafka": true, "zookeeper": true}

// members counts the servers that answer. It is nil if nothing is known.
func members(servers, containers []prom.Series) map[string]Members {
	if len(servers) == 0 {
		return nil
	}
	type program struct{ host, service string }
	ill := map[program]bool{}
	for _, c := range containers {
		host, service := Program(c.Labels)
		ill[program{host, service}] = c.Point.Value != 1
	}
	all := map[string]Members{}
	count := func(name string, up bool) {
		m := all[name]
		if m.All++; up {
			m.Up++
		}
		all[name] = m
	}
	for _, s := range servers {
		host, service := Program(s.Labels)
		count(Kind(service), s.Point.Value == 1 && !ill[program{host, service}])
	}
	asked := map[string]bool{}
	for name := range all {
		asked[name] = true
	}
	for p, isIll := range ill {
		if name := Kind(p.service); clusters[name] && !asked[name] {
			count(name, !isIll)
		}
	}
	return all
}

// Laptop is the name of the machine if everything runs on one.
const Laptop = "local"

// Program says which program on which machine the labels of a rule mean. The
// service is empty for the machine itself. The host is empty if nobody knows it.
func Program(l prom.Labels) (host, service string) {
	host, service = l["host"], l["service"]
	instance, _, _ := strings.Cut(l["instance"], ":")
	switch {
	case l["server"] != "": // a database that the monitor itself asks
		return "", service
	case host == "" && service != "" && instance != "": // each server has its own container
		return Laptop, instance
	case l["cluster"] == Laptop:
		return Laptop, service
	case service != "" || l["role"] != "": // only the agents, which stand for the machine, have a role
		return host, service
	}
	switch l["cluster"] {
	case "bookie", "kafka":
		service = l["cluster"]
	case "connection", "chat": // where they have machines of their own
		service = l["cluster"]
	case "app", "shared":
		service = "gateway"
	}
	return host, service
}

// Kind is the service without the number that it has on a laptop: chat for
// chat-2.
func Kind(service string) string {
	name := strings.TrimRight(service, "0123456789")
	if short, ok := strings.CutSuffix(name, "-"); ok && name != service {
		return short
	}
	return service
}
