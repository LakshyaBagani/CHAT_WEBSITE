// Package metrics has the metrics that only this service has.
package metrics

import (
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/user"
)

// Metrics of the User service.
type Metrics struct {
	OTPSent        *prometheus.CounterVec
	Logins         *prometheus.CounterVec
	Refreshes      *prometheus.CounterVec
	DevicesRemoved *prometheus.CounterVec
	ContactChecks  prometheus.Counter
	AclUnsynced    *Unsynced
}

// New registers them.
func New(reg prometheus.Registerer) *Metrics {
	counter := func(name, help string, labels ...string) *prometheus.CounterVec {
		return prometheus.NewCounterVec(prometheus.CounterOpts{Name: name, Help: help}, labels)
	}
	m := &Metrics{
		OTPSent:        counter("user_otp_sent_total", "Requests for a login code.", "result"),
		Logins:         counter("user_login_total", "Login codes checked.", "result"),
		Refreshes:      counter("user_refresh_total", "Token refreshes.", "result"),
		DevicesRemoved: counter("user_devices_removed_total", "Devices removed.", "reason"),
		ContactChecks: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "user_contact_checks_total", Help: "Phone numbers looked up.",
		}),
		AclUnsynced: &Unsynced{now: time.Now, since: map[user.ID]time.Time{}},
	}
	reg.MustRegister(m.OTPSent, m.Logins, m.Refreshes, m.DevicesRemoved, m.ContactChecks, m.AclUnsynced)
	return m
}

// Unsynced knows since when each user's block list waits to be written to
// Redis. The table has no such time, so it counts from the first look.
type Unsynced struct {
	now func() time.Time

	mu    sync.Mutex
	since map[user.ID]time.Time
}

// Set replaces the list of waiting users. Those that waited before keep their time.
func (u *Unsynced) Set(ids []user.ID) {
	u.mu.Lock()
	defer u.mu.Unlock()
	next := make(map[user.ID]time.Time, len(ids))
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
	"How long the oldest block or deletion waits to be written to Redis.", nil, nil)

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
