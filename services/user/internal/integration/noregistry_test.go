//go:build integration

package integration

import "github.com/prometheus/client_golang/prometheus"

// noRegistry lets each test have its own metrics.
type noRegistry struct{}

func (noRegistry) Register(prometheus.Collector) error  { return nil }
func (noRegistry) MustRegister(...prometheus.Collector) {}
func (noRegistry) Unregister(prometheus.Collector) bool { return true }
