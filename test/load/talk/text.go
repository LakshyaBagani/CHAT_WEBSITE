package talk

import (
	"strconv"
	"strings"
	"unicode/utf8"
)

const (
	unique  = 257 // from this length on, a text names its own number, so no two are alike
	tries   = 4   // to find a phrase that still fits
	lineIn  = 6   // one sentence in so many starts a new line
	smileIn = 5   // one more emoji after so many sentences
	linkIn  = 4   // one long text in so many has a link and not only a number
)

// writer builds a text of an exact length.
type writer struct {
	strings.Builder
	dice
	left  int    // bytes that are still missing
	chars int    // that may still come
	pace  int    // bytes that 1,024 characters need on average, or 0 for any
	used  int    // characters so far; only counted if there is a pace
	said  string // the last phrase
}

// add writes a whole piece, or nothing if the rest could not be reached after it.
// A piece is never cut, so emoji and combined characters stay whole.
func (w *writer) add(piece string) bool {
	if len(piece) > w.left {
		return false
	}
	if w.pace > 0 {
		n := utf8.RuneCountInString(piece)
		if n > w.chars || w.left-len(piece) > utf8.UTFMax*(w.chars-n) {
			return false
		}
		w.chars, w.used = w.chars-n, w.used+n
	}
	w.WriteString(piece)
	w.left -= len(piece)
	return true
}

// Text makes the text of a message, with exactly as many bytes as the item says.
func (p *Profile) Text(n uint64, it Item) string {
	size := min(max(it.Bytes, 0), MaxBytes)
	w := writer{dice: dice(p.bits(drawText, n)), left: size, chars: MaxChars}
	list := languages
	if size > MaxChars {
		list, w.pace = languages[firstWide:], size/4+1
	}
	w.Grow(size)
	last := "" // the emoji at the end
	if it.Emoji {
		last = w.emoji()
		w.left -= len(last)
		w.chars -= utf8.RuneCountInString(last)
	}
	w.sentences(n, size, list[w.pick(len(list))], it.Emoji)
	w.fill()
	w.WriteString(last)
	return w.String()
}

// emoji picks one that still fits; there must be room for one of four bytes.
func (w *writer) emoji() string {
	if w.pace == 0 {
		if e := emojis[w.pick(len(emojis))]; len(e) <= w.left {
			return e
		}
	}
	return emojis[w.pick(plainEmojis)]
}

// sentences writes phrases until none fits any more.
func (w *writer) sentences(n uint64, size int, l language, smile bool) {
	for i := 0; ; i++ {
		if i == 1 && size >= unique {
			w.number(n)
		}
		if !w.phrase(l) {
			return
		}
		switch {
		case size >= unique && w.pick(lineIn) == 0:
			w.add("\n")
		case w.add(l.stops[w.pick(len(l.stops))]):
		}
		if smile && w.pick(smileIn) == 0 && w.left >= shortestEmoji {
			w.add(w.emoji())
			w.add(" ")
		}
	}
}

// phrase writes one that fits. If the text needs more bytes for each character
// than the language has, it takes ornamental letters.
func (w *writer) phrase(l language) bool {
	list := l.phrases
	if w.pace > 0 && w.Len()<<10 < w.used*w.pace {
		list = fancy
	}
	for range tries {
		i := w.pick(len(list))
		if list[i] == w.said { // nobody says the same twice in a row
			i = (i + 1) % len(list)
		}
		if w.add(list[i]) {
			w.said = list[i]
			return true
		}
	}
	return w.pace > 0 && w.add(fancy[w.pick(len(fancy))])
}

// number writes the number of the message, sometimes as a link that nobody opens.
func (w *writer) number(n uint64) {
	var b [64]byte
	text := append(b[:0], "no. "...)
	if w.pick(linkIn) == 0 {
		text = append(b[:0], "https://example.com/p/"...)
	}
	w.add(string(append(strconv.AppendUint(text, n, 36), ' ')))
}

// fill writes the rest: short words, or characters of four bytes if there may be
// only few more characters.
func (w *writer) fill() {
	for w.left > 0 {
		if w.pace > 0 && w.left > w.chars {
			w.wide()
			continue
		}
		long := 1 + w.pick(len(fillers)-1)
		if w.Len() == 0 {
			long = min(long, w.left)
		} else if long = min(long, w.left-1); long == 0 {
			w.add(".")
			continue
		} else if r, _ := utf8.DecodeLastRuneInString(w.String()); r != ' ' && r != '\n' {
			w.add(" ")
		}
		w.add(fillers[long][w.pick(len(fillers[long]))])
	}
}

// wide writes one more character, as long as it may be. It is only asked if more
// bytes than characters are left, so there are at least two.
func (w *writer) wide() {
	switch letters := "𝓪𝓮𝓲𝓸𝓾𝓷𝓼𝓽"; {
	case w.left >= 4:
		at := 4 * w.pick(len(letters)/4)
		w.add(letters[at : at+4])
	case w.left == 3:
		w.add("。")
	default:
		w.add("é")
	}
}
