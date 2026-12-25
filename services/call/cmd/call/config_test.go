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
		"defaults":           {},
		"short ringing":      {"RING_FOR", "10ms", "RING_FOR"},
		"one person":         {"MAX_CALL_PEOPLE", "1", "MAX_CALL_PEOPLE"},
		"too many people":    {"MAX_CALL_PEOPLE", "33", "MAX_CALL_PEOPLE"},
		"too many ring":      {"MAX_RING_MEMBERS", "33", "MAX_RING_MEMBERS"},
		"no relay":           {"TURN_URLS", "", "TURN_URLS"},
		"wrong relay":        {"TURN_URLS", secret, "TURN_URLS"},
		"no TURN secret":     {"TURN_SECRET", "", "TURN_SECRET"},
		"no LiveKit secret":  {"LIVEKIT_API_SECRET", "", "LIVEKIT_API_SECRET"},
		"wrong LiveKit":      {"LIVEKIT_URL", "ws://" + secret, "LIVEKIT_URL"},
		"wrong LiveKit apps": {"LIVEKIT_PUBLIC_URL", secret, "LIVEKIT_PUBLIC_URL"},
	} {
		env := map[string]string{"APP_ENV": "dev", "SERVICE_NAME": "call", "INSTANCE_ID": "call-1",
			"KAFKA_BROKERS": "kafka:9092", "REDIS_ADDR": "redis:6379", "REDIS_PASSWORD": secret,
			"TURN_URLS": "turn:localhost:13478?transport=udp,turn:localhost:13478?transport=tcp", "TURN_SECRET": secret,
			"LIVEKIT_URL": "http://livekit:7880", "LIVEKIT_API_KEY": "key", "LIVEKIT_API_SECRET": secret}
		if tt.key != "" {
			env[tt.key] = tt.value
		}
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
