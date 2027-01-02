// Package metrics holds the Chat service's own measurements.
package metrics

import "github.com/prometheus/client_golang/prometheus"

// Metrics are used by all packages of the service.
type Metrics struct {
	Sends           *prometheus.CounterVec // by result
	SendSeconds     prometheus.Histogram
	DeliverySeconds prometheus.Histogram
	BatchRequests   prometheus.Histogram
	BatchResults    *prometheus.CounterVec
	PlainWrites     *prometheus.CounterVec
	Actors          prometheus.Gauge
	CacheBytes      prometheus.Gauge
	Cache           *prometheus.CounterVec
	Master          *prometheus.GaugeVec
	Epoch           *prometheus.GaugeVec
	TakeoverSeconds prometheus.Histogram
	Fenced          prometheus.Counter

	// FanoutWait shows whether CHAT_FANOUT_CALLS is too low.
	FanoutWait *prometheus.HistogramVec // by topic

	// EntriesTaken falls again when the giver gets its answer, so it shows what is lost if
	// this server dies now: the giver must try again.
	EntriesTaken *prometheus.GaugeVec // by kind: EntryTicks or EntryOther

	Reports *prometheus.CounterVec // by result: ReportTaken and others

	// Acks is nil while CHAT_ACK_BATCH is off.
	Acks *Acks

	SettleSeconds *prometheus.HistogramVec // of copies and ticks; no labels, so it is not there before the first one
	DirectTasks   *prometheus.CounterVec   // by reason
}

// Kinds of entries that another server gives to this one.
const (
	EntryTicks = "ticks"
	EntryOther = "other"
)

// Results of telling a master what became of its task. Each server counts for
// itself: a report that one server has sent is taken or dropped by another one.
const (
	ReportSent    = "sent"
	ReportFailed  = "failed" // the server did not answer, or there is no master
	ReportTaken   = "taken"
	ReportDropped = "dropped" // no actor, or too many were waiting
)

// New registers the metrics.
func New(reg prometheus.Registerer) *Metrics {
	fast := []float64{.001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10}
	m := &Metrics{
		Sends: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "chat_send_total", Help: "Answers to messages, by result."}, []string{"result"}),
		SendSeconds: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "chat_send_seconds", Help: "Time to answer a message.", Buckets: fast}),
		DeliverySeconds: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "chat_delivery_seconds", Help: "From saved to queued on a connection.", Buckets: fast}),
		BatchRequests: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "chat_batch_requests", Help: "Requests in one batch.", Buckets: []float64{0, 1, 2, 4, 8, 16, 32}}),
		BatchResults: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "chat_batch_result_total", Help: "Batches by result."}, []string{"result"}),
		PlainWrites: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "chat_plain_write_total", Help: "Writes without a condition, by result."}, []string{"result"}),
		Actors:     prometheus.NewGauge(prometheus.GaugeOpts{Name: "chat_actors", Help: "Active users."}),
		CacheBytes: prometheus.NewGauge(prometheus.GaugeOpts{Name: "chat_cache_bytes", Help: "Memory of cached logs, roughly."}),
		Cache: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "chat_cache_total", Help: "First requests of users: hit means that the slave's copy was used."}, []string{"result"}),
		Master: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "chat_master", Help: "1 if this server is master of the shard."}, []string{"shard"}),
		Epoch: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "chat_epoch", Help: "Number of this server as master of the shard."}, []string{"shard"}),
		TakeoverSeconds: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "chat_takeover_seconds", Help: "From becoming master until all hints are read.", Buckets: append(fast, 30, 60)}),
		Fenced: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "chat_fenced_total", Help: "Users that this server lost to a newer master."}),
		FanoutWait: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "chat_fanout_wait_seconds",
			Help:    "Time that a call for the entries of other users waited until it could start.",
			Buckets: fast}, []string{"topic"}),
		EntriesTaken: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "chat_entries_taken", Help: "Entries that other servers gave to this one and that are not answered yet, by kind."}, []string{"kind"}),
		Reports: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "chat_settle_reports_total", Help: "Reports about copies and ticks to the masters that have them as tasks."}, []string{"result"}),
		SettleSeconds: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "chat_settle_seconds", Help: "From a copy or tick to the moment when every log has it.",
			Buckets: append(fast, 30, 60, 300)}, nil),
		DirectTasks: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "chat_direct_tasks_total", Help: "Copies and ticks that this server brings to the logs without Kafka, by reason."}, []string{"reason"}),
	}
	reg.MustRegister(m.Sends, m.SendSeconds, m.DeliverySeconds, m.BatchRequests, m.BatchResults, m.PlainWrites, m.Actors,
		m.CacheBytes, m.Cache, m.Master, m.Epoch, m.TakeoverSeconds, m.Fenced,
		m.FanoutWait, m.EntriesTaken, m.Reports, m.SettleSeconds, m.DirectTasks)
	return m
}

// WatchTasks reports the unfinished tasks. now is called for each scrape and
// returns their number and the age of the oldest in seconds.
func WatchTasks(reg prometheus.Registerer, now func() (waiting int, oldest float64)) {
	reg.MustRegister(&tasks{now})
}

type tasks struct{ now func() (int, float64) }

var (
	waitingDesc = prometheus.NewDesc("chat_tasks_waiting", "Saved work that Kafka has not confirmed yet.", nil, nil)
	oldestDesc  = prometheus.NewDesc("chat_oldest_task_seconds", "Age of the oldest unfinished task.", nil, nil)
)

func (t *tasks) Describe(ch chan<- *prometheus.Desc) { ch <- waitingDesc; ch <- oldestDesc }

func (t *tasks) Collect(ch chan<- prometheus.Metric) {
	waiting, oldest := t.now()
	ch <- prometheus.MustNewConstMetric(waitingDesc, prometheus.GaugeValue, float64(waiting))
	ch <- prometheus.MustNewConstMetric(oldestDesc, prometheus.GaugeValue, oldest)
}
