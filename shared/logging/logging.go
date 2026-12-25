// Package logging sets up JSON logs and hides values that must not be logged.
package logging

import (
	"context"
	"io"
	"log/slog"
	"slices"

	"go.opentelemetry.io/otel/trace"
)

// Field names used by every service, so that one search works across all logs.
const (
	KeyUserID    = "user_id"
	KeyDeviceID  = "device_id"
	KeyMessageID = "message_id"
	KeyChatID    = "chat_id"
)

// Options describe the server that writes the logs.
type Options struct {
	Service  string
	Instance string
	Level    slog.Level
}

// New returns a logger that writes JSON lines to w. Each record also goes to
// the extra handlers, for example the one that sends logs to the collector.
//
// Use the ...Context methods (InfoContext, ErrorContext): they add trace_id,
// span_id and the fields from With.
func New(w io.Writer, o Options, extra ...slog.Handler) *slog.Logger {
	handlers := append([]slog.Handler{slog.NewJSONHandler(w, &slog.HandlerOptions{Level: o.Level})}, extra...)
	h := &contextHandler{level: o.Level, next: slog.NewMultiHandler(handlers...)}
	return slog.New(h).With("service", o.Service, "instance", o.Instance)
}

type attrsKey struct{}

// With returns a context whose log records carry these fields.
func With(ctx context.Context, attrs ...slog.Attr) context.Context {
	old, _ := ctx.Value(attrsKey{}).([]slog.Attr)
	return context.WithValue(ctx, attrsKey{}, slices.Concat(old, attrs))
}

// contextHandler applies the level for all handlers behind it and adds the
// fields that travel in the context.
type contextHandler struct {
	level slog.Level
	next  slog.Handler
}

func (h *contextHandler) Enabled(_ context.Context, l slog.Level) bool { return l >= h.level }

func (h *contextHandler) Handle(ctx context.Context, r slog.Record) error {
	r = r.Clone()
	if sc := trace.SpanContextFromContext(ctx); sc.IsValid() {
		r.AddAttrs(
			slog.String("trace_id", sc.TraceID().String()),
			slog.String("span_id", sc.SpanID().String()),
		)
	}
	if attrs, ok := ctx.Value(attrsKey{}).([]slog.Attr); ok {
		r.AddAttrs(attrs...)
	}
	return h.next.Handle(ctx, r)
}

func (h *contextHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return &contextHandler{level: h.level, next: h.next.WithAttrs(attrs)}
}

func (h *contextHandler) WithGroup(name string) slog.Handler {
	return &contextHandler{level: h.level, next: h.next.WithGroup(name)}
}
