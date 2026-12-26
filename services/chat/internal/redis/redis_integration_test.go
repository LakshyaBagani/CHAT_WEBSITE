//go:build integration

package redis

import (
	"context"
	"crypto/tls"
	"testing"

	"github.com/google/uuid"

	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/testkit"
)

func TestTLS(t *testing.T) {
	testkit.CheckRedisTLS(t, func(ctx context.Context, addr, password string, tlsConfig *tls.Config) error {
		measure := func(context.Context, string, string) func(error) { return func(error) {} }
		store := Open(addr, logging.NewSecret(password), tlsConfig, measure, func(string, bool) {})
		defer store.Close()
		_, _, err := store.Pair(ctx, uuid.NewString(), uuid.NewString())
		return err
	})
}
