package call

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// Metrics are the numbers that only this service has.
type Metrics struct {
	started   *prometheus.CounterVec
	ended     *prometheus.CounterVec
	answer    prometheus.Histogram
	active    *prometheus.GaugeVec
	timerLate prometheus.Histogram
}

// NewMetrics registers the metrics.
func NewMetrics(reg prometheus.Registerer) *Metrics {
	m := &Metrics{
		started: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "call_started_total", Help: "Calls started.",
		}, []string{"kind"}),
		ended: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "call_ended_total", Help: "Calls that stopped, by the reason.",
		}, []string{"kind", "reason"}),
		answer: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "call_answer_seconds", Help: "Time from the start to the first answer.",
			Buckets: []float64{1, 2, 5, 10, 15, 20, 30, 45, 60},
		}),
		active: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "call_active",
			Help: "Calls answered minus answered calls ended, since this server started. Add up all servers.",
		}, []string{"kind"}),
		timerLate: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "call_timer_late_seconds", Help: "How late a due timer was handled.",
			Buckets: []float64{.1, .25, .5, 1, 2, 5, 10, 30, 60},
		}),
	}
	reg.MustRegister(m.started, m.ended, m.answer, m.active, m.timerLate)
	return m
}

func (m *Metrics) created(c Call) {
	m.started.WithLabelValues(string(c.Kind)).Inc()
	if c.State == Running {
		m.active.WithLabelValues(string(c.Kind)).Inc()
	}
}

// moved counts what a saved change did.
func (m *Metrics) moved(from State, c Call, now time.Time) {
	kind := string(c.Kind)
	if from == Ringing && c.State == Running {
		m.active.WithLabelValues(kind).Inc()
		m.answer.Observe(max(0, now.Sub(c.StartedAt).Seconds()))
	}
	if (from == Ringing || from == Running) && c.IsOver() {
		m.ended.WithLabelValues(kind, string(c.Reason)).Inc()
		if from == Running {
			m.active.WithLabelValues(kind).Dec()
		}
	}
}
