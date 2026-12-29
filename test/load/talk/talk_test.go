package talk

import (
	"math"
	"slices"
	"strings"
	"testing"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/mediafile"
)

const draws = 1_000_000

// near compares a count with the share that is wanted.
func near(t *testing.T, what string, n, of int, want float64) {
	t.Helper()
	within := 5 * math.Sqrt(want*(1-want)/float64(of)) // five times the usual error
	if got := float64(n) / float64(of); math.Abs(got-want) > within {
		t.Errorf("%s: %.5f, want %.5f", what, got, want)
	}
}

func TestSharesOfTheMessages(t *testing.T) {
	t.Parallel()
	p := Daily(4101)
	classes := map[string]int{}
	var emoji, reply, forward, typed int
	for n := range uint64(draws) {
		it := p.Item(n)
		i := slices.IndexFunc(p.Texts, func(c Class) bool { return c.Name == it.Class })
		if i < 0 || it.Bytes < p.Texts[i].Least || it.Bytes > p.Texts[i].Most {
			t.Fatalf("message %d is %+v", n, it)
		}
		if it.Reply && it.Forward {
			t.Fatalf("message %d is an answer and forwarded", n)
		}
		if it.Emoji && it.Bytes < shortestEmoji {
			t.Fatalf("no emoji fits into message %d: %+v", n, it)
		}
		classes[it.Class]++
		count(&emoji, it.Emoji)
		count(&reply, it.Reply)
		count(&forward, it.Forward)
		d := p.Pause(n)
		if d != 0 && (d < shortestPause || d > longestPause) {
			t.Fatalf("somebody types for %v", d)
		}
		count(&typed, d > 0)
		if at := p.Offset(n); at < 0 || at >= 1 {
			t.Fatalf("message %d is at %v of its second", n, at)
		}
	}
	for _, c := range p.Texts {
		near(t, c.Name, classes[c.Name], draws, c.Share)
	}
	near(t, "emoji", emoji, draws, 0.20)
	near(t, "answers", reply, draws, 0.08)
	near(t, "forwarded", forward, draws, 0.02)
	near(t, "typing", typed, draws, 0.50)
}

func count(n *int, yes bool) {
	if yes {
		*n++
	}
}

func TestSharesOfTheActions(t *testing.T) {
	t.Parallel()
	p := Daily(4101)
	var first, again, none, edits, deletes, read int
	by := make([]int, 10)
	within := func(d, least, most time.Duration) {
		if d < least || d > most {
			t.Errorf("%v is not between %v and %v", d, least, most)
		}
	}
	for i := range uint32(draws) {
		from, seq := 2+i%5000, 1+i/5000
		if r, ok := p.Reaction(from, seq, len(by)); ok {
			first++
			by[r.By]++
			within(r.After, soonestReaction, latestReaction)
			if len(r.Emoji) == 0 || len(r.Emoji) > 32 {
				t.Fatalf("a reaction is %q", r.Emoji)
			}
			switch r.Then {
			case Rereact:
				again++
				if r.Other == r.Emoji || r.Other == "" {
					t.Fatalf("%q is changed into %q", r.Emoji, r.Other)
				}
			case Unreact:
				none++
			}
			if r.Then != 0 {
				within(r.Later, soonestReaction, latestReaction)
			}
		}
		if what, after, ok := p.Change(from, seq); ok {
			within(after, soonestChange, latestChange)
			count(&edits, what == Edit)
			count(&deletes, what == Delete)
		}
		if after, ok := p.Look(from, seq, i%7); ok {
			read++
			within(after, soonestLook, latestLook)
		}
	}
	near(t, "first reactions", first, draws, 0.04)
	near(t, "changed ones", again, draws, 0.005)
	near(t, "removed ones", none, draws, 0.005)
	near(t, "edits", edits, draws, 0.005)
	near(t, "deletes", deletes, draws, 0.0025)
	near(t, "read copies", read, draws, 0.5)
	for i, n := range by {
		near(t, "person "+string(rune('0'+i)), n, first, 0.1)
	}
	if _, ok := p.Reaction(2, 1, 0); ok {
		t.Error("nobody has got it, and somebody reacts")
	}
}

func TestSharesOfTheFiles(t *testing.T) {
	t.Parallel()
	const files = 200_000
	p := Daily(4101)
	kinds, bytes := map[Family]int{}, map[Family]float64{}
	var all float64
	for k := range uint64(files) {
		f, spec := p.File(k)
		kinds[f]++
		bytes[f] += float64(spec.Bytes)
		all += float64(spec.Bytes)
		i := slices.IndexFunc(p.Files, func(x Kind) bool { return x.Family == f })
		if f == GIF {
			if spec != (mediafile.Spec{}) {
				t.Fatalf("a link has the file %+v", spec)
			}
			continue
		}
		if !slices.ContainsFunc(p.Files[i].Formats, func(x Format) bool {
			return x.Name == spec.Format && x.Least <= spec.Bytes && spec.Bytes <= x.Most
		}) {
			t.Fatalf("%v is %+v", f, spec)
		}
	}
	for _, k := range p.Files {
		near(t, k.Family.String(), kinds[k.Family], files, k.Share)
		t.Logf("%s: %.0f KiB on average", k.Family, bytes[k.Family]/float64(kinds[k.Family])/kib)
	}
	t.Logf("all: %.0f KiB on average, links to GIPHY with 0", all/files/kib)
}

func TestSharesAddUp(t *testing.T) {
	p := Daily(1)
	whole := func(what string, sum float64) {
		if math.Abs(sum-1) > 1e-9 {
			t.Errorf("%s: %v", what, sum)
		}
	}
	var texts, files float64
	for _, c := range p.Texts {
		texts += c.Share
	}
	for _, k := range p.Files {
		files += k.Share
		formats := 0.0
		for _, f := range k.Formats {
			formats += f.Share
		}
		if k.Family != GIF {
			whole(k.Family.String(), formats)
		}
	}
	whole("texts", texts)
	whole("files", files)
}

// everything is all that a seed decides about a number.
func everything(p *Profile, n uint64) []any {
	it := p.Item(n)
	family, spec := p.File(n)
	reaction, ok := p.Reaction(uint32(n), 7, 10)
	what, after, changed := p.Change(uint32(n), 7)
	look, read := p.Look(uint32(n), 7, 3)
	return []any{it, p.Text(n, it), family, spec, p.Offset(n), p.Pause(n), reaction, ok, what, after, changed, look, read}
}

func TestSeeds(t *testing.T) {
	a, b, c := Daily(1), Daily(1), Daily(2)
	same := make([]int, len(everything(a, 0)))
	for n := range uint64(1000) {
		x, y, z := everything(a, n), everything(b, n), everything(c, n)
		if !slices.Equal(x, y) {
			t.Fatalf("number %d: %v and %v with the same seed", n, x, y)
		}
		for i := range x {
			count(&same[i], x[i] == z[i])
		}
	}
	for i, n := range same {
		if n > 995 {
			t.Errorf("value %d is the same with another seed", i)
		}
	}
}

func hasEmoji(s string) bool {
	return slices.ContainsFunc(emojis, func(e string) bool { return strings.Contains(s, e) })
}

func TestTexts(t *testing.T) {
	t.Parallel()
	p := Daily(4101)
	seen := map[string]bool{}
	scripts := map[string]int{}
	quick := map[string]bool{}
	for n := range uint64(100_000) {
		it := p.Item(n)
		s := p.Text(n, it)
		first, _ := utf8.DecodeRuneInString(s)
		switch {
		case len(s) != it.Bytes || !utf8.ValidString(s):
			t.Fatalf("message %d has %d bytes, want %d, valid: %v: %q", n, len(s), it.Bytes, utf8.ValidString(s), s)
		case utf8.RuneCountInString(s) > MaxChars:
			t.Fatalf("message %d has %d characters", n, utf8.RuneCountInString(s))
		case hasEmoji(s) != it.Emoji:
			t.Fatalf("message %d: %+v, %q", n, it, s)
		case unicode.Is(unicode.M, first) || first == '\u200d':
			t.Fatalf("message %d begins inside a character: %q", n, s)
		}
		if it.Bytes >= unique {
			if seen[s] {
				t.Fatalf("message %d says the same as another one", n)
			}
			seen[s] = true
		} else {
			quick[s] = true
		}
		for name, table := range map[string]*unicode.RangeTable{
			"Hindi": unicode.Devanagari, "Arabic": unicode.Arabic, "Japanese": unicode.Hiragana, "Russian": unicode.Cyrillic, "marks": unicode.Mn,
		} {
			if strings.ContainsFunc(s, func(r rune) bool { return unicode.Is(table, r) }) {
				scripts[name]++
			}
		}
		for _, part := range []string{"\n", "https://example.com/", "\u200d"} {
			if strings.Contains(s, part) {
				scripts[part]++
			}
		}
	}
	if len(scripts) != 8 {
		t.Errorf("only these are used: %v", scripts)
	}
	for what, n := range scripts {
		if n < 1000 {
			t.Errorf("only %d texts have %q", n, what)
		}
	}
	if len(quick) < 40_000 {
		t.Errorf("only %d different short texts", len(quick))
	}
}

// Each length must work, with and without an emoji.
func TestEachLength(t *testing.T) {
	t.Parallel()
	p := Daily(3)
	for size := 1; size <= MaxBytes; size++ {
		for _, emoji := range []bool{false, size >= shortestEmoji} {
			s := p.Text(uint64(size), Item{Bytes: size, Emoji: emoji})
			if len(s) != size || !utf8.ValidString(s) || utf8.RuneCountInString(s) > MaxChars || hasEmoji(s) != emoji {
				t.Fatalf("%d bytes, emoji %v: %d bytes, %d characters", size, emoji, len(s), utf8.RuneCountInString(s))
			}
		}
	}
}

func TestMarks(t *testing.T) {
	for _, f := range Families() {
		if back, n := Unmark(Mark(f, 15<<20)); back != f || n != 15<<20 {
			t.Errorf("%v became %v with %d bytes", f, back, n)
		}
	}
}

// The five shares of the texts together: a worker makes up to 4,000 a second.
func BenchmarkText(b *testing.B) {
	p := Daily(4101)
	b.ReportAllocs()
	for n := uint64(0); b.Loop(); n++ {
		_ = p.Text(n, p.Item(n))
	}
}
