// Package metrics has the metrics that only this service has.
package metrics

import "github.com/prometheus/client_golang/prometheus"

// Metrics of the Notification service.
type Metrics struct {
	Sent      *prometheus.CounterVec
	Dropped   *prometheus.CounterVec
	BadTokens prometheus.Counter
	Seconds   prometheus.Histogram
	Age       prometheus.Histogram
}

// New registers them.
func New(reg prometheus.Registerer) *Metrics {
	m := &Metrics{
		Sent: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "push_sent_total", Help: "Pushes given to a provider.",
		}, []string{"platform", "kind", "result"}),
		Dropped: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "push_dropped_total", Help: "Commands that needed no push.",
		}, []string{"reason"}),
		BadTokens: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "push_bad_tokens_total", Help: "Push tokens that a provider called invalid.",
		}),
		Seconds: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "push_seconds", Help: "Time of one call to a provider.",
			Buckets: []float64{.01, .025, .05, .1, .25, .5, 1, 2.5, 5},
		}),
		Age: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "push_age_seconds", Help: "Time from the command to the push.",
			Buckets: []float64{.05, .1, .25, .5, 1, 2.5, 5, 10, 30, 60, 300, 3600},
		}),
	}
	reg.MustRegister(m.Sent, m.Dropped, m.BadTokens, m.Seconds, m.Age)
	return m
}
