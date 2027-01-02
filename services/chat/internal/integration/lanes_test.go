//go:build integration

package integration

import (
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// watchCalls counts the calls of each second until the returned function is called, and
// logs them: after a crash they must not grow without end.
func (c *cluster) watchCalls(t *testing.T, l *load) (finish func()) {
	now := func() map[string]float64 {
		c.mu.Lock()
		defer c.mu.Unlock()
		all := maps.Clone(c.tries)
		if all == nil {
			all = map[string]float64{}
		}
		all["pushes"], all["messages"] = float64(c.devices.pushes.Load()), float64(l.sends.Load())
		return all
	}
	stop, done := make(chan struct{}), make(chan struct{})
	perSecond := map[string][]float64{}
	go func() {
		defer close(done)
		tick := time.NewTicker(time.Second)
		defer tick.Stop()
		for before, n := now(), 0; ; n++ {
			select {
			case <-stop:
				return
			case <-tick.C:
			}
			after := now()
			for name := range after {
				if perSecond[name] == nil {
					perSecond[name] = make([]float64, n) // it was 0 until now
				}
				perSecond[name] = append(perSecond[name], after[name]-before[name])
			}
			before = after
		}
	}()
	return sync.OnceFunc(func() {
		close(stop)
		<-done
		for _, name := range slices.Sorted(maps.Keys(perSecond)) {
			v := slices.Sorted(slices.Values(perSecond[name]))
			sum := 0.0
			for _, x := range v {
				sum += x
			}
			t.Logf("CALLS %s: %.0f in %d s; a second: median %.0f, most %.0f; in order %s", name, sum, len(v), v[len(v)/2], v[len(v)-1],
				strings.Trim(fmt.Sprint(perSecond[name]), "[]"))
		}
	})
}

// testLostConnectionServers ends one Connection server after the other without a word,
// under load. Its devices come back at another server, as the apps do. The Chat servers
// still have calls in the lanes to the lost one.
func testLostConnectionServers(t *testing.T, c *cluster) {
	d := c.devices
	if len(d.addrs) < 2 {
		t.Skip("NOT RUN: it needs TEST_CONNECTION_SERVERS of 2 or more")
	}
	l := startLoad(t, c, 24, 4)
	defer c.watchCalls(t, l)()
	all := append(slices.Clone(l.people), l.webs...)
	// change moves the devices whose server is another one now.
	change := func(lost int, apply func()) (moved int) {
		before := make([]string, len(all))
		for i, x := range all {
			before[i] = d.of(x.user)
		}
		d.mu.Lock()
		d.lost = lost
		d.mu.Unlock()
		apply()
		var wg sync.WaitGroup
		for i, x := range all {
			if d.of(x.user) == before[i] {
				continue
			}
			moved++
			wg.Go(func() {
				x.drop()
				time.Sleep(rand.N(time.Second)) // an app waits a little
				x.connect()
			})
		}
		wg.Wait()
		return moved
	}
	moved := 0
	const rounds = 8
	for i := range rounds {
		time.Sleep(time.Second + rand.N(time.Second))
		victim := i % len(d.addrs)
		moved += change(victim, d.stops[victim])
		time.Sleep(time.Second + rand.N(2*time.Second))
		_, d.stops[victim] = d.start(t, d.addrs[victim])
		moved += change(-1, func() {})
	}
	time.Sleep(2 * time.Second)
	t.Logf("%d Connection servers were lost, devices connected again %d times", rounds, moved)
	if moved == 0 {
		t.Error("no device was on a lost server; the test has shown nothing")
	}
	l.finish(t)
}

// drop ends the connection without telling anybody: its server is gone.
func (d *device) drop() {
	d.mu.Lock()
	conn, stop := d.conn, d.stop
	d.conn, d.stop = "", nil
	d.mu.Unlock()
	d.c.devices.mu.Lock()
	delete(d.c.devices.byConn, conn)
	d.c.devices.mu.Unlock()
	stop()
}
