package testkit

import (
	"os"
	"strings"
	"testing"
	"time"
)

func TestClockMovesOnlyWhenTold(t *testing.T) {
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	c := NewClock(start)
	if !c.Now().Equal(start) {
		t.Errorf("Now = %v, want %v", c.Now(), start)
	}
	c.Advance(time.Hour)
	if want := start.Add(time.Hour); !c.Now().Equal(want) {
		t.Errorf("Now = %v, want %v", c.Now(), want)
	}
}

func TestEventuallyReturnsOnceTrue(t *testing.T) {
	calls := 0
	Eventually(t, time.Minute, "the third call", func() bool { calls++; return calls == 3 })
	if calls != 3 {
		t.Errorf("%d calls, want 3", calls)
	}
}

// Tests must run against the versions that the local setup uses.
func TestImagesAreTheOnesInCompose(t *testing.T) {
	compose, err := os.ReadFile("../../deploy/compose.yaml")
	if err != nil {
		t.Fatal(err)
	}
	for _, image := range []string{postgresImage, redisImage, kafkaImage, bookKeeperImage, zookeeperImage, storageImage} {
		if !strings.Contains(string(compose), "image: "+image+"\n") {
			t.Errorf("%s is not in deploy/compose.yaml", image)
		}
	}
}
