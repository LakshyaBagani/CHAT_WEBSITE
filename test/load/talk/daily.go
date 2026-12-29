package talk

import (
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/mediafile"
)

const (
	kib = 1 << 10
	mib = 1 << 20

	// MaxChars is what the backend takes as a text.
	MaxChars = 4096
	// MaxBytes is the longest text: all its characters have four bytes.
	MaxBytes = 4 * MaxChars

	shortestEmoji = 4 // bytes
)

// The bounds of what people wait for.
const (
	soonestReaction, latestReaction = 2 * time.Second, 3 * time.Minute
	soonestLook, latestLook         = time.Second, 5 * time.Minute
	soonestChange, latestChange     = 5 * time.Second, 2 * time.Minute
	shortestPause, longestPause     = time.Second, 8 * time.Second
)

// Daily is the profile of a day.
func Daily(seed uint64) *Profile {
	return &Profile{
		Version: "daily-1", Algorithm: Algorithm, Seed: seed,
		Texts: []Class{
			{"quick", 0.35, 1, 64},
			{"short", 0.35, 65, 256},
			{"medium", 0.20, 257, 1024},
			{"long", 0.09, 1025, 4096},
			{"longest", 0.01, 4097, MaxBytes},
		},
		Emoji: 0.20, Reply: 0.08, Forward: 0.02,
		React: 0.04, Rereact: 0.125, Unreact: 0.125, // 4 + 0.5 + 0.5 for 100 messages
		Edit: 0.005, Delete: 0.0025, Read: 0.50, Typing: 0.50,
		Files: []Kind{
			{Photo, 0.50, []Format{
				{mediafile.JPEG, 0.35, 30 * kib, 300 * kib},
				{mediafile.PNG, 0.15, 30 * kib, 300 * kib},
				{mediafile.WebP, 0.15, 30 * kib, 300 * kib},
				{mediafile.JPEG, 0.33, 300 * kib, 2 * mib},
				{mediafile.JPEG, 0.02, 2 * mib, 8 * mib},
			}},
			{Video, 0.15, []Format{
				{mediafile.MP4, 0.85, mib / 2, 5 * mib},
				{mediafile.MP4, 0.15, 5 * mib, 15 * mib},
			}},
			{GIF, 0.10, nil},
			{Sticker, 0.10, []Format{{mediafile.Sticker, 1, 5 * kib, 128 * kib}}},
			{Voice, 0.10, []Format{{mediafile.Opus, 1, 20 * kib, 500 * kib}}},
			{Document, 0.05, []Format{
				{mediafile.PDF, 0.60, 10 * kib, 2 * mib},
				{mediafile.Plain, 0.20, 10 * kib, 200 * kib},
				{mediafile.GIF, 0.20, 50 * kib, 600 * kib},
			}},
		},
	}
}

// Item says what message number n of the plan holds.
func (p *Profile) Item(n uint64) Item {
	var it Item
	roll, room := p.roll(drawClass, n), 0.0 // room: share of the texts in which an emoji fits
	for _, c := range p.Texts {
		if roll >= 0 {
			it.Class, it.Bytes = c.Name, c.Least+below(p.roll(drawBytes, n), c.Most-c.Least+1)
		}
		roll -= c.Share
		room += c.Share * float64(c.Most-max(c.Least, shortestEmoji)+1) / float64(c.Most-c.Least+1)
	}
	it.Emoji = it.Bytes >= shortestEmoji && p.roll(drawEmoji, n)*room < p.Emoji
	answer := p.roll(drawAnswer, n)
	it.Reply = answer < p.Reply
	it.Forward = !it.Reply && answer < p.Reply+p.Forward
	return it
}

// File says what upload number k is. A link to GIPHY has no spec.
func (p *Profile) File(k uint64) (Family, mediafile.Spec) {
	if len(p.Files) == 0 {
		return Fixed, mediafile.Spec{}
	}
	roll, i := p.roll(drawFamily, k), 0
	for ; i < len(p.Files)-1 && roll >= p.Files[i].Share; i++ {
		roll -= p.Files[i].Share
	}
	kind := p.Files[i]
	if len(kind.Formats) == 0 {
		return kind.Family, mediafile.Spec{}
	}
	roll, i = p.roll(drawFormat, k), 0
	for ; i < len(kind.Formats)-1 && roll >= kind.Formats[i].Share; i++ {
		roll -= kind.Formats[i].Share
	}
	f := kind.Formats[i]
	size := int(about(p.roll(drawSize, k), float64(f.Least), float64(f.Most)))
	return kind.Family, mediafile.Spec{Format: f.Name, Bytes: size, Seed: p.bits(drawFile, k)}
}

// Offset is where in its second message number n is written, from 0 to below 1.
func (p *Profile) Offset(n uint64) float64 { return p.roll(drawOffset, n) }

// Pause is how long somebody types before message number n, or 0.
func (p *Profile) Pause(n uint64) time.Duration {
	if p.roll(drawTyping, n) >= p.Typing {
		return 0
	}
	return delay(p.roll(drawPause, n), shortestPause, longestPause)
}

// message is a number for a message that its receivers know too.
func message(from, seq uint32) uint64 { return uint64(from)<<32 | uint64(seq) }

// Reaction says who reacts to a message, if so many people get it. Whoever gets a
// message knows only its sender and its number there, so that must be enough. It
// is false if nobody does.
func (p *Profile) Reaction(from, seq uint32, people int) (Reaction, bool) {
	m := message(from, seq)
	if people < 1 || p.roll(drawReact, m) >= p.React {
		return Reaction{}, false
	}
	first := below(p.roll(drawReactEmoji, m), len(reactions))
	r := Reaction{
		By: below(p.roll(drawBy, m), people), Emoji: reactions[first],
		After: delay(p.roll(drawReactAfter, m), soonestReaction, latestReaction),
	}
	switch then := p.roll(drawThen, m); {
	case then < p.Rereact:
		r.Then = Rereact
		r.Other = reactions[(first+1+below(p.roll(drawOther, m), len(reactions)-1))%len(reactions)]
	case then < p.Rereact+p.Unreact:
		r.Then = Unreact
	default:
		return r, true
	}
	r.Later = delay(p.roll(drawLater, m), soonestReaction, latestReaction)
	return r, true
}

// Change says whether the sender edits or deletes a message after its tick.
func (p *Profile) Change(from, seq uint32) (what Family, after time.Duration, ok bool) {
	m := message(from, seq)
	switch roll := p.roll(drawChange, m); {
	case roll < p.Edit:
		what = Edit
	case roll < p.Edit+p.Delete:
		what = Delete
	default:
		return 0, 0, false
	}
	return what, delay(p.roll(drawChangeAfter, m), soonestChange, latestChange), true
}

// Look says when somebody reads a message that has arrived, or false for never.
func (p *Profile) Look(from, seq, by uint32) (after time.Duration, ok bool) {
	copyOf := scramble(message(from, seq)+step) + uint64(by)
	if p.roll(drawRead, copyOf) >= p.Read {
		return 0, false
	}
	return delay(p.roll(drawLook, copyOf), soonestLook, latestLook), true
}
