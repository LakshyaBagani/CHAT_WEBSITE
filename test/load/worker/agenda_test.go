package worker

import (
	"context"
	"math/rand/v2"
	"slices"
	"testing"
	"testing/synctest"
	"time"
)

func TestAgenda(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		var did []time.Duration
		a := newAgenda(100, func(want time.Duration, at time.Time) {
			if time.Since(start) != want || !at.Equal(start.Add(want)) {
				t.Errorf("%v is done after %v", want, time.Since(start))
			}
			did = append(did, want)
		})
		ctx, cancel := context.WithCancel(t.Context())
		ended := make(chan struct{})
		go func() { defer close(ended); a.run(ctx) }()
		synctest.Wait()
		for range 100 {
			in := time.Duration(1+rand.IntN(1000)) * 10 * time.Millisecond
			if !a.add(start.Add(in), in) {
				t.Fatal("there is no room")
			}
		}
		if a.add(start, 0) {
			t.Error("there is no limit")
		}
		time.Sleep(11 * time.Second)
		synctest.Wait()
		if len(did) != 100 || !slices.IsSorted(did) {
			t.Errorf("%d things in the order %v", len(did), did)
		}
		a.add(time.Now().Add(time.Second), 0)
		a.close()
		if !a.add(time.Now(), 0) || len(a.items) != 0 {
			t.Error("the agenda goes on after its end")
		}
		time.Sleep(2 * time.Second)
		cancel()
		<-ended
		if len(did) != 100 {
			t.Error("something is done after the end")
		}
	})
}
