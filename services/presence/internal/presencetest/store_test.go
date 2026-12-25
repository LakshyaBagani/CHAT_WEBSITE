package presencetest_test

import (
	"testing"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/presence/internal/presencetest"
)

func TestStore(t *testing.T) {
	t.Parallel()
	presencetest.CheckStore(t, presencetest.NewStore())
}
