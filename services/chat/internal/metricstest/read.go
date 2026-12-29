// Package metricstest reads metrics in tests.
package metricstest

import (
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
)

// Values are the metrics by name and labels, such as "chat_ack_bytes" or
// "chat_ack_batches_total count". A histogram has its sum and its number of
// samples, as "name sum" and "name number" after the labels.
type Values map[string]float64

// Read returns all metrics of a registry.
func Read(t testing.TB, reg prometheus.Gatherer) Values {
	t.Helper()
	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	values := Values{}
	for _, f := range families {
		for _, m := range f.GetMetric() {
			key := []string{f.GetName()}
			for _, label := range m.GetLabel() {
				key = append(key, label.GetValue())
			}
			name := strings.Join(key, " ")
			switch {
			case m.Counter != nil:
				values[name] = m.GetCounter().GetValue()
			case m.Gauge != nil:
				values[name] = m.GetGauge().GetValue()
			case m.Histogram != nil:
				values[name+" sum"] = m.GetHistogram().GetSampleSum()
				values[name+" number"] = float64(m.GetHistogram().GetSampleCount())
			}
		}
	}
	return values
}

// Sum adds the values of a metric for all its labels.
func (v Values) Sum(name string) (sum float64) {
	for key, value := range v {
		if key == name || strings.HasPrefix(key, name+" ") {
			sum += value
		}
	}
	return sum
}
