package metrics

import "github.com/prometheus/client_golang/prometheus"

// Acks measures the acks of devices while CHAT_ACK_BATCH is on.
type Acks struct {
	Received     *prometheus.CounterVec   // by result
	Settled      *prometheus.CounterVec   // by way
	Batches      *prometheus.CounterVec   // by reason
	BatchAcks    prometheus.Histogram     //
	BatchUsers   prometheus.Histogram     //
	StageSeconds *prometheus.HistogramVec // by stage
	TimerLate    prometheus.Histogram     //
	Retries      prometheus.Counter       //
	Stale        *prometheus.CounterVec   // by what
	LevelChanges *prometheus.CounterVec   // by level
	SendsRefused prometheus.Counter       //
	SavedNumbers prometheus.Counter       //
}

// Results of an ack that came in. The first two are new progress.
const (
	AckNew       = "new"            // the first of its device that waits
	AckMerged    = "merged"         // its device has one that waits already
	AckTicks     = "ticks_only"     // it is only noted, and goes with the next write
	AckDuplicate = "duplicate"      // it brings nothing new
	AckUnknown   = "unknown_device" // the device is not known or was removed
	AckBusy      = "busy"           // refused: there is no memory left
)

// Stages of an ack.
const (
	StageInbox = "inbox" // until the actor has it; not a part of StageAll
	StageOpen  = "open"  // until its batch is due
	StagePlace = "place" // until the user may save
	StageActor = "actor" // until the actor begins
	StageWrite = "write" // until it is saved, with the wait for a slot
	StageAll   = "all"   // from the first ack of a user that waits until all are saved
)

// NewAcks registers the metrics.
func NewAcks(reg prometheus.Registerer) *Acks {
	fast := []float64{.001, .0025, .005, .01, .025, .05, .1, .15, .2, .25, .3, .5, 1, 2.5, 5, 10, 30}
	size := []float64{1, 2, 4, 8, 16, 32, 64, 128, 256, 511, 512, 1024}
	counters := func(name, help, label string) *prometheus.CounterVec {
		return prometheus.NewCounterVec(prometheus.CounterOpts{Name: name, Help: help}, []string{label})
	}
	histogram := func(name, help string, buckets []float64) prometheus.Histogram {
		return prometheus.NewHistogram(prometheus.HistogramOpts{Name: name, Help: help, Buckets: buckets})
	}
	m := &Acks{
		Received:   counters("chat_ack_received_total", "Acks of devices, by result.", "result"),
		Settled:    counters("chat_ack_settled_total", "New acks that do not wait any more, by way.", "way"),
		Batches:    counters("chat_ack_batches_total", "Batches of acks of all users that became due, by reason.", "reason"),
		BatchAcks:  histogram("chat_ack_batch_acks", "New acks in one batch.", size),
		BatchUsers: histogram("chat_ack_batch_users", "Users in one batch. Each needs a write of its own.", size),
		StageSeconds: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "chat_ack_stage_seconds", Help: "Time that acks spent in each stage.", Buckets: fast}, []string{"stage"}),
		TimerLate: histogram("chat_ack_timer_late_seconds", "How late the timer made a batch due.", fast),
		Retries:   prometheus.NewCounter(prometheus.CounterOpts{Name: "chat_ack_retries_total", Help: "Writes of acks that failed and are tried again."}),
		Stale:     counters("chat_ack_stale_total", "Timers and answers that came too late to matter.", "what"),
		LevelChanges: counters("chat_ack_level_changes_total",
			"Changes of the memory level: calm, draining or throttled.", "level"),
		SendsRefused: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "chat_ack_sends_refused_total", Help: "Messages refused because acks take too much memory."}),
		SavedNumbers: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "chat_ack_numbers_saved_total", Help: "Numbers of devices that were saved. Several acks can become one."}),
	}
	reg.MustRegister(m.Received, m.Settled, m.Batches, m.BatchAcks, m.BatchUsers, m.StageSeconds, m.TimerLate,
		m.Retries, m.Stale, m.LevelChanges, m.SendsRefused, m.SavedNumbers)
	return m
}

// AckLoad is what waits at one moment.
type AckLoad struct {
	Acks int // new ones in the open batch
	// Users by state.
	Open, Due, Saving, Retrying int
	Writing                     int // users whose write is on its way, with a place or without
	Bytes, PeakBytes, Limit     int64
	Level                       int     // 0 calm, 1 draining, 2 throttled
	OldestSeconds               float64 // age of the oldest ack that is not saved
}

// WatchAcks reports what waits. now is called for each scrape.
func WatchAcks(reg prometheus.Registerer, now func() AckLoad) { reg.MustRegister(&ackLoad{now}) }

type ackLoad struct{ now func() AckLoad }

var (
	ackOpenDesc   = prometheus.NewDesc("chat_ack_open", "New acks in the open batch.", nil, nil)
	ackUsersDesc  = prometheus.NewDesc("chat_ack_users", "Users with acks that are not saved, by state.", []string{"state"}, nil)
	ackBytesDesc  = prometheus.NewDesc("chat_ack_bytes", "Memory reserved for acks.", nil, nil)
	ackPeakDesc   = prometheus.NewDesc("chat_ack_bytes_peak", "The most memory that was reserved for acks since the start.", nil, nil)
	ackLimitDesc  = prometheus.NewDesc("chat_ack_bytes_limit", "Memory that acks can reserve.", nil, nil)
	ackLevelDesc  = prometheus.NewDesc("chat_ack_level", "0 calm, 1 draining, 2 throttled.", nil, nil)
	ackOldestDesc = prometheus.NewDesc("chat_ack_oldest_seconds", "Age of the oldest ack that is not saved.", nil, nil)
)

func (a *ackLoad) Describe(ch chan<- *prometheus.Desc) {
	for _, d := range []*prometheus.Desc{ackOpenDesc, ackUsersDesc, ackBytesDesc, ackPeakDesc, ackLimitDesc, ackLevelDesc, ackOldestDesc} {
		ch <- d
	}
}

func (a *ackLoad) Collect(ch chan<- prometheus.Metric) {
	l := a.now()
	gauge := func(d *prometheus.Desc, v float64, labels ...string) {
		ch <- prometheus.MustNewConstMetric(d, prometheus.GaugeValue, v, labels...)
	}
	gauge(ackOpenDesc, float64(l.Acks))
	gauge(ackUsersDesc, float64(l.Open), "open")
	gauge(ackUsersDesc, float64(l.Due), "due")
	gauge(ackUsersDesc, float64(l.Saving), "saving")
	gauge(ackUsersDesc, float64(l.Retrying), "retrying")
	gauge(ackUsersDesc, float64(l.Writing), "writing")
	gauge(ackBytesDesc, float64(l.Bytes))
	gauge(ackPeakDesc, float64(l.PeakBytes))
	gauge(ackLimitDesc, float64(l.Limit))
	gauge(ackLevelDesc, float64(l.Level))
	gauge(ackOldestDesc, l.OldestSeconds)
}
