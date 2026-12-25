//go:build e2e && !chaos

package e2e

import "time"

// soon is the limit for what should take less than a second.
const soon = 15 * time.Second
