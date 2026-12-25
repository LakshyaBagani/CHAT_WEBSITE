// Package metrics has the metrics that only this service has.
package metrics

import (
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
)

// Metrics of the Group service.
type Metrics struct {
	Changes     *prometheus.CounterVec
	AclWrites   prometheus.Histogram
	AclLoads    prometheus.Counter
	AclUnsynced *Unsynced
}

// New registers them.
func New(reg prometheus.Registerer) *Metrics {
	m := &Metrics{
		Changes: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "group_changes_total", Help: "Requests to change a group.",
		}, []string{"action", "result"}),
		AclWrites: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "group_acl_write_seconds", Help: "Time to write a member list to Redis, with its standbys.",
			Buckets: []float64{.0005, .001, .0025, .005, .01, .025, .05, .1, .25, .5, 1},
		}),
		AclLoads: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "group_acl_loads_total", Help: "Member lists loaded after a miss in Redis.",
		}),
		AclUnsynced: &Unsynced{now: time.Now, since: map[uuid.UUID]time.Time{}},
	}
	reg.MustRegister(m.Changes, m.AclWrites, m.AclLoads, m.AclUnsynced)
	return m
}

// Unsynced knows since when each group's member list waits to be written to
// Redis. The table has no such time, so it counts from the first look.
type Unsynced struct {
	now func() time.Time

	mu    sync.Mutex
	since map[uuid.UUID]time.Time
}

// Set replaces the list of waiting groups. Those that waited before keep their
// time.
func (u *Unsynced) Set(ids []uuid.UUID) {
	u.mu.Lock()
	defer u.mu.Unlock()
	next := make(map[uuid.UUID]time.Time, len(ids))
	for _, id := range ids {
		at, waiting := u.since[id]
		if !waiting {
			at = u.now()
		}
		next[id] = at
	}
	u.since = next
}

var unsyncedDesc = prometheus.NewDesc("acl_unsynced_oldest_seconds",
	"How long the oldest change of a group waits to be written to Redis.", nil, nil)

func (u *Unsynced) Describe(ch chan<- *prometheus.Desc) { ch <- unsyncedDesc }

func (u *Unsynced) Collect(ch chan<- prometheus.Metric) {
	u.mu.Lock()
	now, oldest := u.now(), 0.0
	for _, at := range u.since {
		oldest = max(oldest, now.Sub(at).Seconds())
	}
	u.mu.Unlock()
	ch <- prometheus.MustNewConstMetric(unsyncedDesc, prometheus.GaugeValue, oldest)
}
