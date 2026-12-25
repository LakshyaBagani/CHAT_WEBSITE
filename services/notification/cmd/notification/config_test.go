package main

import (
	"strings"
	"testing"

	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/config"
)

func TestSettings(t *testing.T) {
	dev := map[string]string{
		"APP_ENV": "dev", "SERVICE_NAME": "notification", "INSTANCE_ID": "notification-1", "POSTGRES_DSN": "postgres://x",
		"REDIS_ADDR": "redis:6379", "REDIS_PASSWORD": "p", "KAFKA_BROKERS": "kafka:9092", "USER_ADDR": "dns:///user:9090",
		"GROUP_ADDR": "dns:///group:9090", "CHAT_ADDR": "dns:///chat:9090", "PUSH_SENDER": "dev",
	}
	real := map[string]string{"PUSH_SENDER": "real", "FCM_CREDENTIALS_FILE": "/f", "APNS_KEY_FILE": "/k", "APNS_KEY_ID": "k",
		"APNS_TEAM_ID": "t", "APNS_TOPIC": "app"}
	for name, tt := range map[string]struct {
		real            bool
		env             string
		variable, value string
		ok              bool
	}{
		"dev":                         {false, "dev", "LOG_LEVEL", "info", true},
		"dev sender in production":    {false, "prod", "PUSH_SENDER", "dev", false},
		"no sender":                   {false, "dev", "PUSH_SENDER", "", false},
		"unknown sender":              {false, "dev", "PUSH_SENDER", "email", false},
		"no Chat":                     {false, "dev", "CHAT_ADDR", "", false},
		"real in production":          {true, "prod", "LOG_LEVEL", "info", true},
		"no credentials":              {true, "prod", "FCM_CREDENTIALS_FILE", "", false},
		"no topic":                    {true, "prod", "APNS_TOPIC", "", false},
		"without TLS":                 {true, "prod", "APNS_BASE_URL", "http://fake", false},
		"without TLS for development": {true, "dev", "FCM_BASE_URL", "http://fake", true},
		"no address":                  {true, "dev", "FCM_BASE_URL", "fake", false},
	} {
		t.Run(name, func(t *testing.T) {
			var s settings
			err := config.LoadFrom(func(key string) (string, bool) {
				switch {
				case key == tt.variable:
					return tt.value, true
				case key == "APP_ENV":
					return tt.env, true
				case tt.real && real[key] != "":
					return real[key], true
				}
				v, ok := dev[key]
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
