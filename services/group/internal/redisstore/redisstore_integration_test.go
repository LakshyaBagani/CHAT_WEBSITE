//go:build integration

package redisstore

import (
	"context"
	"crypto/tls"
	"log/slog"
	"testing"

	"github.com/google/uuid"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/group/internal/group"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/telemetry"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/testkit"
)

func TestTLS(t *testing.T) {
	tel, err := telemetry.New(t.Context(), telemetry.Options{Service: "group"}, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	testkit.CheckRedisTLS(t, func(ctx context.Context, addr, password string, tlsConfig *tls.Config) error {
		store := Open(Options{Addr: addr, Password: logging.NewSecret(password), TLS: tlsConfig}, tel)
		defer store.Close()
		_, err := store.Acls(ctx, []group.ID{{UUID: uuid.New()}})
		return err
	})
}
