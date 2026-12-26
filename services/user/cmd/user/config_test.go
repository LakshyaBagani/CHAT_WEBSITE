package main

import (
	"strings"
	"testing"

	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/config"
)

func TestSettings(t *testing.T) {
	const secret = "0123456789abcdef0123456789abcdef"
	base := map[string]string{
		"APP_ENV": "dev", "SERVICE_NAME": "user", "INSTANCE_ID": "user-1", "POSTGRES_DSN": "postgres://x", "REDIS_ADDR": "redis:6379",
		"REDIS_PASSWORD": "p", "REDIS_WAIT_REPLICAS": "0", "KAFKA_BROKERS": "kafka:9092", "JWT_KEYS_DIR": "/keys",
		"OTP_PEPPER": secret, "REFRESH_KEY": secret, "SMS_SENDER": "dev", "MEDIA_ADDR": "dns:///media:9090",
	}
	twilio := map[string]string{"APP_ENV": "prod", "CHAT_ADDR": "dns:///chat:9090", "SMS_SENDER": "twilio",
		"TWILIO_ACCOUNT_SID": "AC1", "TWILIO_AUTH_TOKEN": "t", "TWILIO_FROM": "+1"}
	with := func(changes ...string) map[string]string {
		m := map[string]string{}
		for k, v := range twilio {
			m[k] = v
		}
		for i := 0; i < len(changes); i += 2 {
			m[changes[i]] = changes[i+1]
		}
		return m
	}
	tests := map[string]struct {
		change  map[string]string
		problem string // "": none
	}{
		"dev":                       {nil, ""},
		"prod":                      {twilio, ""},
		"dev sender in prod":        {with("SMS_SENDER", "dev"), "SMS_SENDER"},
		"open cookie in prod":       {with("COOKIE_SECURE", "false"), "COOKIE_SECURE"},
		"no Chat in prod":           {with("CHAT_ADDR", ""), "CHAT_ADDR"},
		"Twilio without encryption": {with("TWILIO_BASE_URL", "http://sms"), "TWILIO_BASE_URL"},
		"Twilio without account":    {with("TWILIO_AUTH_TOKEN", ""), "TWILIO_AUTH_TOKEN"},
		"Twilio Verify":             {with("SMS_SENDER", "twilio_verify", "TWILIO_VERIFY_SERVICE", "VA1", "TWILIO_API_KEY", "SK1", "TWILIO_API_SECRET", "s"), ""},
		"Verify without key":        {with("SMS_SENDER", "twilio_verify", "TWILIO_VERIFY_SERVICE", "VA1"), "TWILIO_API_KEY"},
		"Verify without encryption": {with("SMS_SENDER", "twilio_verify", "TWILIO_VERIFY_SERVICE", "VA1", "TWILIO_API_KEY", "SK1", "TWILIO_API_SECRET", "s", "TWILIO_VERIFY_URL", "http://sms"), "TWILIO_VERIFY_URL"},
		"unknown sender":            {map[string]string{"SMS_SENDER": "pigeon"}, "SMS_SENDER"},
		"short key":                 {map[string]string{"REFRESH_KEY": "short"}, "REFRESH_KEY"},
		"short pepper":              {map[string]string{"OTP_PEPPER": "short"}, "OTP_PEPPER"},
		"long access token":         {map[string]string{"ACCESS_TOKEN_TTL": "24h"}, "ACCESS_TOKEN_TTL"},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			var s settings
			err := config.LoadFrom(func(key string) (string, bool) {
				if v, changed := tt.change[key]; changed {
					return v, true
				}
				v, ok := base[key]
				return v, ok
			}, &s)
			if err == nil {
				err = s.check()
			}
			if tt.problem == "" && err != nil || tt.problem != "" && (err == nil || !strings.Contains(err.Error(), tt.problem)) {
				t.Errorf("got %v, want a problem with %q", err, tt.problem)
			}
			if err != nil && strings.Contains(err.Error(), "short\"") {
				t.Error("the error shows the value")
			}
		})
	}
}
