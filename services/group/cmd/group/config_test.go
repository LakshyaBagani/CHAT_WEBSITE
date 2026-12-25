package main

import (
	"strings"
	"testing"

	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/config"
)

func TestSettings(t *testing.T) {
	base := map[string]string{
		"APP_ENV": "dev", "SERVICE_NAME": "group", "INSTANCE_ID": "group-1", "POSTGRES_DSN": "postgres://x", "REDIS_ADDR": "redis:6379",
		"REDIS_PASSWORD": "p", "REDIS_WAIT_REPLICAS": "0", "KAFKA_BROKERS": "kafka:9092", "USER_ADDR": "dns:///user:9090",
	}
	for name, tt := range map[string]struct {
		variable, value string
		ok              bool
	}{
		"as it is":            {"LOG_LEVEL", "info", true},
		"small groups":        {"MAX_GROUP_MEMBERS", "2", true},
		"groups of one":       {"MAX_GROUP_MEMBERS", "1", false},
		"more than the table": {"MAX_GROUP_MEMBERS", "1025", false},
		"negative standbys":   {"REDIS_WAIT_REPLICAS", "-1", false},
		"standbys not given":  {"REDIS_WAIT_REPLICAS", "", false},
		"no User service":     {"USER_ADDR", "", false},
	} {
		t.Run(name, func(t *testing.T) {
			var s settings
			err := config.LoadFrom(func(key string) (string, bool) {
				if key == tt.variable {
					return tt.value, true
				}
				v, ok := base[key]
				return v, ok
			}, &s)
			if err == nil {
				err = s.check()
			}
			if (err == nil) != tt.ok || err != nil && !strings.Contains(err.Error(), tt.variable) {
				t.Errorf("got %v", err)
			}
		})
	}
}
