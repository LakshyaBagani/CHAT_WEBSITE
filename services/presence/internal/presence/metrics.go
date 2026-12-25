package presence

import "github.com/prometheus/client_golang/prometheus"

// kind says what an update tells.
type kind string

const (
	kindOnline  kind = "online"
	kindOffline kind = "offline"
	kindTyping  kind = "typing"
	kindRefresh kind = "refresh" // the present state, sent again
)

// reason says why an update was dropped.
type reason string

const (
	reasonBusy       reason = "busy" // too many typing calls at once
	reasonRedis      reason = "redis"
	reasonACL        reason = "acl" // blocks or members are not known
	reasonConnection reason = "connection"
)

// Metrics are the numbers that only this service has.
type Metrics struct {
	updates  *prometheus.CounterVec
	dropped  *prometheus.CounterVec
	watchers prometheus.Histogram
}

// NewMetrics registers the metrics.
func NewMetrics(reg prometheus.Registerer) *Metrics {
	m := &Metrics{
		updates: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "presence_updates_total", Help: "Updates that reached a device.",
		}, []string{"kind"}),
		dropped: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "presence_dropped_total", Help: "Updates given up; a refresh corrects online states.",
		}, []string{"reason"}),
		watchers: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "presence_watchers", Help: "Devices that have the chat open, at each update.",
			Buckets: []float64{0, 1, 2, 5, 10, 25, 100, 1000, 10000},
		}),
	}
	reg.MustRegister(m.updates, m.dropped, m.watchers)
	return m
}
