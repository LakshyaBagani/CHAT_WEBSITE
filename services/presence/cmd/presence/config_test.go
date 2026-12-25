package main

import (
	"strings"
	"testing"

	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/config"
)

func TestSettings(t *testing.T) {
	t.Parallel()
	const secret = "pw-7f3k-not-for-logs"
	for name, tt := range map[string]struct{ key, value, problem string }{
		"defaults":     {},
		"short TTL":    {"PRESENCE_TTL", "30s", "PRESENCE_TTL"},
		"no typing":    {"TYPING_MAX_IN_FLIGHT", "0", "TYPING_MAX_IN_FLIGHT"},
		"secret twice": {"PRESENCE_TTL", secret, "PRESENCE_TTL"},
	} {
		env := map[string]string{"APP_ENV": "dev", "SERVICE_NAME": "presence", "INSTANCE_ID": "presence-1",
			"KAFKA_BROKERS": "kafka:9092", "REDIS_ADDR": "redis:6379", "REDIS_PASSWORD": secret, tt.key: tt.value}
		var s settings
		err := config.LoadFrom(func(key string) (string, bool) { v, ok := env[key]; return v, ok }, &s)
		if err == nil {
			err = s.check()
		}
		if tt.problem == "" && err != nil || tt.problem != "" && (err == nil || !strings.Contains(err.Error(), tt.problem)) {
			t.Errorf("%s: %v", name, err)
		}
		if err != nil && strings.Contains(err.Error(), secret) {
			t.Errorf("%s: the error shows the value", name)
		}
	}
}
