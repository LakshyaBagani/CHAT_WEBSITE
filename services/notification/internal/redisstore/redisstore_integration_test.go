//go:build integration

package redisstore

import (
	"context"
	"crypto/tls"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/notification/internal/notification"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/telemetry"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/testkit"
)

func TestTLS(t *testing.T) {
	tel, err := telemetry.New(t.Context(), telemetry.Options{Service: "notification"}, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	testkit.CheckRedisTLS(t, func(ctx context.Context, addr, password string, tlsConfig *tls.Config) error {
		store := Open(Options{Addr: addr, Password: logging.NewSecret(password), TLS: tlsConfig}, tel)
		defer store.Close()
		_, err := store.Claim(ctx, notification.EventID{UUID: uuid.New()}, notification.ClaimID{UUID: uuid.New()}, time.Minute)
		return err
	})
}
