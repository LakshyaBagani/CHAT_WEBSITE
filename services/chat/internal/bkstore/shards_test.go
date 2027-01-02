package bkstore

import (
	"errors"
	"math/rand/v2"
	"strings"
	"sync"
	"testing"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/actor"
)

func TestTheListOfShardsStays(t *testing.T) {
	t.Parallel()
	ctx, f := t.Context(), newFake(1)
	for _, list := range []string{"s0 s1", "s0 s1"} {
		if err := KeepShards(ctx, f, "chat", list); err != nil {
			t.Fatal(err)
		}
	}
	for _, list := range []string{"s0 s1 s2", "s0", ""} {
		err := KeepShards(ctx, f, "chat", list)
		if !errors.Is(err, actor.ErrOtherShards) || !strings.Contains(err.Error(), "s0 s1 in the namespace chat") {
			t.Errorf("%q: %v", list, err)
		}
	}
	if err := KeepShards(ctx, f, "another", "s0"); err != nil {
		t.Errorf("another namespace: %v", err)
	}
	if err := KeepShards(ctx, f, "chat", "s0 s1"); err != nil {
		t.Errorf("the first list after the others: %v", err)
	}
}

// Nobody can say to which shards the users in these ledgers belong.
func TestLedgersWithoutAListOfShardsAreRefused(t *testing.T) {
	t.Parallel()
	ctx, f := t.Context(), newFake(1)
	if _, err := f.Create(ctx, map[string]string{"namespace": "chat", "range": "s0"}); err != nil {
		t.Fatal(err)
	}
	if err := KeepShards(ctx, f, "chat", "s0"); !errors.Is(err, actor.ErrOtherShards) {
		t.Errorf("%v", err)
	}
	if len(f.nodes) != 0 {
		t.Error("a list was saved")
	}
}

// Servers with two different lists start at the same moment, and calls and answers
// get lost. Only one list wins, and nobody hears that the other one is fine.
func TestOnlyOneListOfShardsWins(t *testing.T) {
	t.Parallel()
	for seed := range uint64(200) {
		f := newFake(seed)
		f.fates = func(rnd *rand.Rand, _ string) fate { return []fate{works, works, failsFirst, failsAfter}[rnd.IntN(4)] }
		var mu sync.Mutex
		accepted, refused := map[string]int{}, map[string]int{}
		var all sync.WaitGroup
		for i := range 8 {
			list := []string{"s0", "s0 s1"}[i%2]
			all.Go(func() {
				for {
					err := KeepShards(t.Context(), f, "chat", list)
					if err != nil && !errors.Is(err, actor.ErrOtherShards) {
						continue // it got lost
					}
					if err == nil { // the winner makes ledgers at once
						_, _ = f.Create(t.Context(), map[string]string{"namespace": "chat"})
					}
					mu.Lock()
					defer mu.Unlock()
					if err == nil {
						accepted[list]++
					} else {
						refused[list]++
					}
					return
				}
			})
		}
		all.Wait()
		if len(accepted) != 1 || len(refused) != 1 {
			t.Fatalf("seed %d: accepted %v, refused %v", seed, accepted, refused)
		}
	}
}
