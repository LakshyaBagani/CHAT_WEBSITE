package talk

import (
	"math"
	"time"
)

// Everything that is drawn has a stream of its own, so one more kind of draw never
// changes another one. The numbers go into the draws: never change them.
const (
	drawClass uint64 = iota + 1
	drawBytes
	drawEmoji
	drawAnswer
	drawText
	drawFamily
	drawFormat
	drawSize
	drawFile
	drawOffset
	drawTyping
	drawPause
	drawReact
	drawBy
	drawReactAfter
	drawReactEmoji
	drawThen
	drawLater
	drawOther
	drawChange
	drawChangeAfter
	drawRead
	drawLook
)

const step = 0x9e3779b97f4a7c15

// scramble is the last part of splitmix64.
func scramble(h uint64) uint64 {
	h = (h ^ h>>30) * 0xbf58476d1ce4e5b9
	h = (h ^ h>>27) * 0x94d049bb133111eb
	return h ^ h>>31
}

// bits looks random, but is always the same for the same stream and number.
func (p *Profile) bits(stream, n uint64) uint64 {
	return scramble(scramble(scramble(p.Seed+step)+stream*step) + (n+1)*step)
}

// unit is a number from 0 to below 1.
func unit(bits uint64) float64 { return float64(bits>>11) / (1 << 53) }

func (p *Profile) roll(stream, n uint64) float64 { return unit(p.bits(stream, n)) }

// below picks one of n.
func below(roll float64, n int) int { return min(int(roll*float64(n)), n-1) }

// about is a length between two ends. Most are near the lower one, and a few are
// very much longer.
func about(roll, least, most float64) float64 {
	return min(least*math.Pow(most/least, roll*roll), most)
}

func delay(roll float64, least, most time.Duration) time.Duration {
	return time.Duration(about(roll, float64(least), float64(most)))
}

// dice gives one number after the other, for a text that needs many.
type dice uint64

func (d *dice) next() uint64 {
	*d += step
	return scramble(uint64(*d))
}

func (d *dice) pick(n int) int { return int((d.next() >> 32) * uint64(n) >> 32) }
