// Package metrics has the metrics that only this service has.
package metrics

import "github.com/prometheus/client_golang/prometheus"

// Results of an upload.
const (
	UploadStarted = "started"
	UploadReady   = "ready"
)

// Metrics of the Media service.
type Metrics struct {
	Uploads      *prometheus.CounterVec
	UploadBytes  prometheus.Counter
	FilesDeleted *prometheus.CounterVec
	Transfers    *prometheus.CounterVec
	PartsWaiting prometheus.Gauge
}

// New registers them.
func New(reg prometheus.Registerer) *Metrics {
	counter := func(name, help string, labels ...string) *prometheus.CounterVec {
		return prometheus.NewCounterVec(prometheus.CounterOpts{Name: name, Help: help}, labels)
	}
	m := &Metrics{
		Uploads: counter("media_uploads_total", "Uploads started and completed.", "kind", "result"),
		UploadBytes: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "media_upload_bytes_total", Help: "Bytes of completed uploads.",
		}),
		FilesDeleted: counter("media_files_deleted_total", "Files deleted.", "reason"),
		Transfers:    counter("media_transfers_total", "History transfers closed.", "outcome"),
		PartsWaiting: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "media_transfer_parts_waiting", Help: "Parts of open transfers that the new device has not saved.",
		}),
	}
	reg.MustRegister(m.Uploads, m.UploadBytes, m.FilesDeleted, m.Transfers, m.PartsWaiting)
	return m
}
