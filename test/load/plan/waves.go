package plan

import (
	"fmt"
	"math"
	"math/rand/v2"
	"time"
)

// Waves is the break test. Real traffic does not grow in a straight line, so
// this does not either: each wave goes higher than the one before by a random
// factor, comes as a jump, as an exponential surge or as a flicker, and is
// followed by a sudden drop. The backend must get through the wave and recover
// in the calm after it.
//
// The waves go on until the ceiling is reached, but not for less than the
// shortest time, and never for more than the longest. A run ends earlier when a
// wave breaks the backend, or with -go-on when the backend has failed for good. The same seed always gives the same waves, so
// that a failure can be repeated.
func Waves(seed int, from, ceiling Level, shortest, longest time.Duration) Timeline {
	r := rand.New(rand.NewPCG(uint64(seed), 0xb4ea)) //nolint:gosec // must be repeatable, not secret
	between := func(a, b float64) float64 { return a + (b-a)*r.Float64() }
	seconds := func(a, b float64) time.Duration { return time.Duration(between(a, b)) * time.Second }
	grow := func(now, most float64) float64 {
		return min(now*math.Exp(between(math.Log(1.2), math.Log(1.9))), most)
	}

	peak := from // the highest so far, for each part
	var t Timeline
	var length time.Duration
	for n := 1; ; n++ {
		what := "messages" // the first wave shows one effect alone
		if n > 1 {
			what = []string{"messages", "users", "everything", "messages and calls"}[r.IntN(4)]
		}
		high := peak
		if what != "users" {
			high.Sends = grow(peak.Sends, ceiling.Sends)
		}
		if what == "users" || what == "everything" {
			high.Users = int(grow(float64(peak.Users), float64(ceiling.Users)))
		}
		if what == "messages and calls" || what == "everything" {
			high.PairCalls = int(math.Ceil(grow(float64(max(peak.PairCalls, 1)), float64(max(ceiling.PairCalls, 1)))))
		}
		low := high
		low.Sends = max(high.Sends*between(0.1, 0.4), 2*Probe)
		if what == "users" || what == "everything" {
			low.Users = max(int(float64(high.Users)*between(0.3, 0.7)), 10)
		}
		low.PairCalls = int(float64(high.PairCalls) * between(0.3, 0.8))
		high, low = possible(high), possible(low)

		var wave Timeline
		up := func(name string, l Level, ramp, hold time.Duration) {
			wave = append(wave, Stage{Name: fmt.Sprintf("wave_%d_%s", n, name), Level: l, Ramp: ramp, Hold: hold, Curve: Exponential, Wave: n, Chained: len(wave) > 0})
		}
		switch r.IntN(3) {
		case 0:
			up("jump", high, 0, seconds(30, 75))
		case 1:
			up("surge", high, seconds(20, 60), seconds(30, 60))
		default:
			for i := range 2 + r.IntN(3) {
				up(fmt.Sprintf("flicker%d", i+1), high, 0, seconds(8, 20))
				up(fmt.Sprintf("gap%d", i+1), low, 0, seconds(5, 15))
			}
			up("jump", high, 0, seconds(20, 40))
		}
		up("calm", low, time.Duration(r.IntN(2))*10*time.Second, seconds(45, 75))

		if length += wave.Length(); length > longest {
			return t
		}
		t = append(t, wave...)
		atTop := high.Sends >= possible(ceiling).Sends && high.Users >= ceiling.Users && high.PairCalls >= ceiling.PairCalls
		if peak = high; atTop && length >= shortest {
			return t
		}
	}
}

// possible lowers a level to what the users can do without breaking the rules
// for each of them, and lets as many write as are needed.
func possible(l Level) Level {
	l.PairCalls = min(l.PairCalls, (l.Users-2)/4)
	l.Sends = min(l.Sends, float64(l.Users)*perSenderInWaves/60*0.95)
	l.Senders = min(max(int(math.Ceil(l.Sends*60/20)), l.Users/5, 1), l.Users)
	return l
}
