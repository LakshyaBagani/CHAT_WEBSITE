package connection

import "github.com/prometheus/client_golang/prometheus"

// Metrics are the numbers that only this service has.
type Metrics struct {
	open         *prometheus.GaugeVec
	opened       prometheus.Counter
	closed       *prometheus.CounterVec
	frames       *prometheus.CounterVec
	frameSeconds *prometheus.HistogramVec
	queueFull    *prometheus.CounterVec
	attachFailed prometheus.Counter
	rateLimited  prometheus.Counter
}

// NewMetrics registers the metrics.
func NewMetrics(reg prometheus.Registerer) *Metrics {
	counter := func(name, help string) prometheus.CounterOpts { return prometheus.CounterOpts{Name: name, Help: help} }
	m := &Metrics{
		open: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "conn_open", Help: "Connected devices.",
		}, []string{"kind"}),
		opened: prometheus.NewCounter(counter("conn_opened_total", "Connections that said hello.")),
		closed: prometheus.NewCounterVec(counter("conn_closed_total",
			"Ended connections by close code; client: closed by the app, lost: broken."), []string{"code"}),
		frames: prometheus.NewCounterVec(counter("conn_frames_total", "Frames read and written."), []string{"direction", "type"}),
		frameSeconds: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "conn_frame_seconds", Help: "Time from reading a frame until it is handled.",
			Buckets: []float64{.001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10},
		}, []string{"type"}),
		queueFull:    prometheus.NewCounterVec(counter("conn_queue_full_total", "Frames that found a full queue."), []string{"queue"}),
		attachFailed: prometheus.NewCounter(counter("conn_attach_failed_total", "Failed tries to attach a device to Chat.")),
		rateLimited:  prometheus.NewCounter(counter("conn_rate_limited_total", "Messages over the limit.")),
	}
	reg.MustRegister(m.open, m.opened, m.closed, m.frames, m.frameSeconds, m.queueFull, m.attachFailed, m.rateLimited)
	return m
}
