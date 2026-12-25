package logging_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"testing"

	"go.opentelemetry.io/otel/trace"

	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
)

func newLogger(buf *bytes.Buffer) *slog.Logger {
	return logging.New(buf, logging.Options{Service: "user", Instance: "user-1", Level: slog.LevelInfo})
}

func decode(t *testing.T, buf *bytes.Buffer) map[string]any {
	t.Helper()
	var line map[string]any
	if err := json.Unmarshal(buf.Bytes(), &line); err != nil {
		t.Fatalf("log line %q is not JSON: %v", buf, err)
	}
	return line
}

func TestSecretsAreHiddenEverywhere(t *testing.T) {
	const raw = "483920-very-secret"
	secret := logging.NewSecret(raw)
	type request struct {
		Code  logging.OTP
		Token *logging.Token
	}
	req := request{Code: secret, Token: &secret}

	tests := map[string]func(*slog.Logger){
		"attribute":       func(l *slog.Logger) { l.Info("x", "code", secret) },
		"pointer":         func(l *slog.Logger) { l.Info("x", "code", &secret) },
		"in a struct":     func(l *slog.Logger) { l.Info("x", "req", req) },
		"in a map":        func(l *slog.Logger) { l.Info("x", "req", map[string]any{"code": secret}) },
		"in a slice":      func(l *slog.Logger) { l.Info("x", "req", []logging.Token{secret}) },
		"formatted":       func(l *slog.Logger) { l.Info(fmt.Sprintf("%v %+v %#v %s", secret, req, req, secret)) },
		"in an error":     func(l *slog.Logger) { l.Info("x", "err", fmt.Errorf("bad code %v", secret)) },
		"with":            func(l *slog.Logger) { l.With("code", secret).Info("x") },
		"in a group":      func(l *slog.Logger) { l.WithGroup("g").Info("x", slog.Group("h", "code", secret)) },
		"context":         func(l *slog.Logger) { l.InfoContext(logging.With(t.Context(), slog.Any("code", secret)), "x") },
		"message content": func(l *slog.Logger) { l.Info("x", "body", logging.Content(secret)) },
	}
	for name, log := range tests {
		t.Run(name, func(t *testing.T) {
			var buf bytes.Buffer
			log(newLogger(&buf))
			if buf.Len() == 0 {
				t.Fatal("nothing was logged")
			}
			if strings.Contains(buf.String(), raw) {
				t.Errorf("the secret is in the log: %s", &buf)
			}
			if !strings.Contains(buf.String(), "[hidden]") {
				t.Errorf("no [hidden] in the log: %s", &buf)
			}
		})
	}
	if got := secret.Reveal(); got != raw {
		t.Errorf("Reveal() = %q, want %q", got, raw)
	}
}

func TestPhoneShowsLastTwoDigits(t *testing.T) {
	tests := map[string]struct{ in, want string }{
		"normal":    {"+919876543210", "***********10"},
		"shortest":  {"123456", "****56"},
		"too short": {"12345", "[hidden]"},
		"empty":     {"", "[hidden]"},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			var buf bytes.Buffer
			newLogger(&buf).Info("x", "phone", logging.NewPhone(tt.in))
			if got := decode(t, &buf)["phone"]; got != tt.want {
				t.Errorf("logged %q, want %q", got, tt.want)
			}
		})
	}
}

func TestRecordCarriesContextFields(t *testing.T) {
	traceID := trace.TraceID{1, 2, 3}
	spanID := trace.SpanID{4, 5}
	ctx := trace.ContextWithSpanContext(t.Context(), trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: traceID, SpanID: spanID,
	}))
	ctx = logging.With(ctx, slog.String(logging.KeyUserID, "u1"))
	// Two children of one context must not see each other's fields.
	first := logging.With(ctx, slog.String(logging.KeyMessageID, "m1"))
	_ = logging.With(ctx, slog.String(logging.KeyMessageID, "m2"))

	var buf bytes.Buffer
	newLogger(&buf).InfoContext(first, "saved")

	line := decode(t, &buf)
	want := map[string]string{
		"service": "user", "instance": "user-1", "msg": "saved",
		"trace_id": traceID.String(), "span_id": spanID.String(),
		"user_id": "u1", "message_id": "m1",
	}
	for key, value := range want {
		if line[key] != value {
			t.Errorf("%s = %v, want %q", key, line[key], value)
		}
	}
}

func TestLevelAppliesToEveryHandler(t *testing.T) {
	var out, collector bytes.Buffer
	log := logging.New(&out, logging.Options{Level: slog.LevelWarn},
		slog.NewJSONHandler(&collector, &slog.HandlerOptions{Level: slog.LevelDebug}))

	log.InfoContext(context.Background(), "quiet")
	if out.Len()+collector.Len() != 0 {
		t.Errorf("info was logged at level warn: %q %q", &out, &collector)
	}
	log.Warn("loud")
	if out.Len() == 0 || collector.Len() == 0 {
		t.Errorf("warn is missing: stdout %q, collector %q", &out, &collector)
	}
}

func TestDebugReachesTheOutput(t *testing.T) {
	var out bytes.Buffer
	logging.New(&out, logging.Options{Level: slog.LevelDebug}).Debug("details")
	if out.Len() == 0 {
		t.Error("nothing was logged at level debug")
	}
}
