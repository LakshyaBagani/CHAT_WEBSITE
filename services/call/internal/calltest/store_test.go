package calltest

import "testing"

func TestStore(t *testing.T) {
	t.Parallel()
	CheckStore(t, NewStore())
}
