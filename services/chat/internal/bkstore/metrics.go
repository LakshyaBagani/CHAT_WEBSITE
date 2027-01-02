package bkstore

import (
	"errors"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/actor"
)

// Metrics are the measurements of one range.
type Metrics struct {
	calls          *prometheus.HistogramVec // by operation and result
	opens          *prometheus.HistogramVec // by result
	failures       prometheus.Counter
	upkeepFailures prometheus.Counter
	appends        prometheus.Histogram
	entries        prometheus.Counter
	changes        prometheus.Counter
	bytes          prometheus.Counter
	cache          *prometheus.CounterVec
	pauses         prometheus.Histogram
	checkpoints    prometheus.Histogram
	moved          prometheus.Counter
	deleted        prometheus.Counter
	deletedBytes   prometheus.Counter
	unknown        prometheus.Counter

	rows, contents, users, cached, live, waiting prometheus.Gauge
}

var seconds = []float64{.0005, .001, .002, .003, .005, .0075, .01, .015, .02, .03, .05, .075, .1, .2, .5, 1, 2, 5, 10, 30}

// NewMetrics makes them and registers them, if there is a registerer.
func NewMetrics(reg prometheus.Registerer, shard string) *Metrics {
	labels := prometheus.Labels{"shard": shard}
	histogram := func(name, help string) prometheus.HistogramOpts {
		return prometheus.HistogramOpts{Name: "chat_bk_" + name, Help: help, ConstLabels: labels, Buckets: seconds}
	}
	counter := func(name, help string) prometheus.Counter {
		return prometheus.NewCounter(prometheus.CounterOpts{Name: "chat_bk_" + name, Help: help, ConstLabels: labels})
	}
	gauge := func(name, help string) prometheus.Gauge {
		return prometheus.NewGauge(prometheus.GaugeOpts{Name: "chat_bk_" + name, Help: help, ConstLabels: labels})
	}
	m := &Metrics{
		calls:          prometheus.NewHistogramVec(histogram("call_seconds", "Calls to the store."), []string{"operation", "result"}),
		opens:          prometheus.NewHistogramVec(histogram("open_seconds", "Opening a range: fencing and reading its ledgers."), []string{"result"}),
		failures:       counter("failures_total", "Times that a range stopped and had to be opened again."),
		upkeepFailures: counter("upkeep_failures_total", "Failed rounds of maintenance."),
		appends:        prometheus.NewHistogram(histogram("append_seconds", "From sending an entry until a quorum has it on disk.")),
		entries:        counter("entries_total", "Entries sent."),
		changes:        counter("changes_total", "Changes in them."),
		bytes:          counter("bytes_total", "Bytes in them, before BookKeeper copies them."),
		cache:          prometheus.NewCounterVec(prometheus.CounterOpts{Name: "chat_bk_contents_read_total", Help: "Contents that were read.", ConstLabels: labels}, []string{"cache"}),
		pauses:         prometheus.NewHistogram(histogram("pause_seconds", "How long changes were held back to end a ledger.")),
		checkpoints:    prometheus.NewHistogram(histogram("checkpoint_seconds", "Writing a checkpoint.")),
		moved:          counter("moved_bytes_total", "Contents that were copied to free their ledger."),
		deleted:        counter("ledgers_deleted_total", "Ledgers that were deleted."),
		deletedBytes:   counter("ledgers_deleted_bytes_total", "Bytes in them, one copy."),
		unknown:        counter("ledgers_unknown_total", "Deleted ledgers that no manifest had named."),
		rows:           gauge("rows", "Rows in memory."),
		contents:       gauge("contents", "Contents that a row needs."),
		users:          gauge("users", "Users in memory."),
		cached:         gauge("cached_bytes", "Contents in the cache."),
		live:           gauge("live_bytes", "Contents that a row needs, one copy."),
		waiting:        gauge("waiting_changes", "Changes that wait to be sent."),
	}
	if reg != nil {
		reg.MustRegister(m.calls, m.opens, m.failures, m.upkeepFailures, m.appends, m.entries, m.changes, m.bytes, m.cache, m.pauses, m.checkpoints,
			m.moved, m.deleted, m.deletedBytes, m.unknown, m.rows, m.contents, m.users, m.cached, m.live, m.waiting)
	}
	return m
}

func (m *Metrics) call(operation string, took time.Duration, err error) {
	result := "ok"
	switch {
	case errors.Is(err, actor.ErrUnknown):
		result = "unknown"
	case errors.Is(err, actor.ErrConflict):
		result = "conflict"
	case errors.Is(err, actor.ErrNewerMaster):
		result = "newer_master"
	case err != nil:
		result = "error"
	}
	m.calls.WithLabelValues(operation, result).Observe(took.Seconds())
}

func (m *Metrics) opened(took time.Duration, err error) {
	result := "ok"
	if err != nil {
		result = "error"
	}
	m.opens.WithLabelValues(result).Observe(took.Seconds())
}

func (m *Metrics) entry(changes, bytes int) {
	m.entries.Inc()
	m.changes.Add(float64(changes))
	m.bytes.Add(float64(bytes))
}

// look reads the size of a term. The caller holds the mutex of the range.
func (m *Metrics) look(t *term) {
	live := int64(0)
	for _, n := range t.st.live {
		live += n
	}
	m.rows.Set(float64(t.st.rows))
	m.contents.Set(float64(len(t.st.contents)))
	m.users.Set(float64(len(t.st.users)))
	m.cached.Set(float64(t.st.cache.used))
	m.live.Set(float64(live))
	m.waiting.Set(float64(len(t.queue)))
}
