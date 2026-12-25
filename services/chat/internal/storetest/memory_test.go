package storetest

import (
	"testing"
	"time"
)

func TestMemory(t *testing.T) {
	t.Parallel()
	Run(t, NewMemory(time.Now))
}
