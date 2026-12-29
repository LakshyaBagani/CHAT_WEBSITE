package mediafile

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"strconv"
	"unicode"
	"unicode/utf8"
)

var words = []string{
	"plan", "week", "table", "river", "north", "paper", "seven", "light", "garden", "number", "train", "market", "window",
	"simple", "answer", "morning", "travel", "letter", "orange", "quiet", "bridge", "summer", "corner", "yellow", "second",
	"winter", "circle", "signal", "copper", "island", "harbour", "station", "evening", "pocket", "ladder", "silver",
}

// sentence has about as many bytes, in plain ASCII without brackets.
func sentence(r *rand.Rand, n int) []byte {
	b := make([]byte, 0, n+10)
	for len(b) < n {
		b = append(append(b, words[r.IntN(len(words))]...), ' ')
	}
	b = b[:len(b)-1]
	b[0] = byte(unicode.ToUpper(rune(b[0])))
	return append(b, '.')
}

// notes is a plain text.
func notes(s Spec) []byte {
	r := rand.New(rand.NewPCG(s.Seed, 1))
	b := fmt.Appendf(make([]byte, 0, max(s.Bytes, 0)+100), "Notes %016x\n\n", s.Seed)
	for len(b) < s.Bytes {
		b = append(append(b, sentence(r, 30+r.IntN(90))...), '\n')
	}
	if len(b) > s.Bytes && s.Bytes > 32 {
		b = append(b[:s.Bytes-1], '\n')
	}
	return b
}

// document is a PDF with some pages of text and, if there is room, a scanned page.
func document(s Spec) []byte {
	const (
		pageBytes = 2400
		around    = 1400 // the parts that are always there
		catalog   = 1
		tree      = 2
		font      = 3
		firstPage = 4
	)
	r := rand.New(rand.NewPCG(s.Seed, 2))
	pages := min(max((s.Bytes-around)/3/pageBytes, 1), 1+r.IntN(8))
	var out bytes.Buffer
	out.Grow(max(s.Bytes, 0) + pageBytes)
	var places []int
	object := func(format string, a ...any) {
		places = append(places, out.Len())
		fmt.Fprintf(&out, "%d 0 obj\n", len(places))
		fmt.Fprintf(&out, format, a...)
		out.WriteString("\nendobj\n")
	}
	stream := func(head string, body []byte) {
		object("<< %s/Length %d >>\nstream\n%s\nendstream", head, len(body), body)
	}

	const page = "<< /Type /Page /Parent 2 0 R /MediaBox [0 0 595 842] /Resources << %s >> /Contents %d 0 R >>"
	out.WriteString("%PDF-1.4\n%\xe2\xe3\xcf\xd3\n")
	fmt.Fprintf(&out, "%% %016x\n", s.Seed)
	object("<< /Type /Catalog /Pages %d 0 R >>", tree)
	kids := ""
	for i := range pages + 1 {
		kids += strconv.Itoa(firstPage+2*i) + " 0 R "
	}
	object("<< /Type /Pages /Count %d /Kids [%s] >>", pages+1, kids)
	object("<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>")
	for i := range pages {
		object(page, fmt.Sprintf("/Font << /F1 %d 0 R >>", font), firstPage+2*i+1)
		body := fmt.Appendf(nil, "BT /F1 11 Tf 14 TL 60 780 Td (Page %d of document %016x) Tj T*", i+1, s.Seed)
		for range 24 {
			body = fmt.Appendf(body, " (%s) Tj T*", sentence(r, 60+r.IntN(20)))
		}
		stream("", append(body, " ET"...))
	}
	// The last page shows grey dots, as a scan of bad quality does.
	image := firstPage + 2*pages + 2
	object(page, fmt.Sprintf("/XObject << /Scan %d 0 R >>", image), image-1)
	stream("", []byte("q 475 0 0 672 60 85 cm /Scan Do Q"))
	left := max(s.Bytes-out.Len()-700-20*pages*2, 256)
	width := max(int(math.Sqrt(float64(left)/1.4)), 16)
	height := left / width
	stream(fmt.Sprintf("/Type /XObject /Subtype /Image /Width %d /Height %d /ColorSpace /DeviceGray /BitsPerComponent 8 ", width, height), noise(s.Seed, width*height))

	start := out.Len()
	fmt.Fprintf(&out, "xref\n0 %d\n0000000000 65535 f \n", len(places)+1)
	for _, at := range places {
		fmt.Fprintf(&out, "%010d 00000 n \n", at)
	}
	fmt.Fprintf(&out, "trailer\n<< /Size %d /Root %d 0 R >>\nstartxref\n%d\n%%%%EOF", len(places)+1, catalog, start)
	return out.Bytes()
}

func checkText(data []byte) error {
	if len(data) == 0 || !utf8.Valid(data) {
		return errors.New("it is no text")
	}
	for _, c := range string(data) {
		if unicode.IsControl(c) && c != '\n' && c != '\r' && c != '\t' {
			return errors.New("there are control characters in the text")
		}
	}
	return nil
}

// checkPDF follows the table at the end to all objects, and looks whether their
// streams are whole. It knows the simple form that this package writes.
func checkPDF(data []byte) error {
	if !bytes.HasPrefix(data, []byte("%PDF-1.")) {
		return errors.New("it is no PDF")
	}
	tail, ok := bytes.CutSuffix(bytes.TrimRight(data, "\r\n "), []byte("%%EOF"))
	i := bytes.LastIndex(tail, []byte("startxref"))
	if !ok || i < 0 {
		return errors.New("the end is missing")
	}
	start, err := strconv.Atoi(string(bytes.TrimSpace(tail[i+len("startxref"):])))
	if err != nil || start < 0 || start >= i {
		return errors.New("the table is nowhere")
	}
	table, trailer, ok := bytes.Cut(tail[start:i], []byte("trailer"))
	lines := bytes.Split(bytes.TrimSpace(table), []byte("\n"))
	if !ok || len(lines) < 4 || string(bytes.TrimSpace(lines[0])) != "xref" || !bytes.Contains(trailer, []byte("/Root")) {
		return errors.New("the table is broken")
	}
	if want := fmt.Sprintf("0 %d", len(lines)-2); string(bytes.TrimSpace(lines[1])) != want {
		return errors.New("the table has another length")
	}
	pages := 0
	end := start
	for n := len(lines) - 3; n >= 1; n-- { // from the last one, so the end of each is known
		var at, generation int
		var kind string
		if _, err := fmt.Sscanf(string(lines[n+2]), "%d %d %s", &at, &generation, &kind); err != nil || kind != "n" || at < 0 || at >= end {
			return fmt.Errorf("object %d is nowhere", n)
		}
		body := data[at:end]
		if !bytes.HasPrefix(body, fmt.Appendf(nil, "%d %d obj", n, generation)) || !bytes.HasSuffix(bytes.TrimSpace(body), []byte("endobj")) {
			return fmt.Errorf("object %d is not whole", n)
		}
		if !streamFits(body) {
			return fmt.Errorf("the stream of object %d is not whole", n)
		}
		if bytes.Contains(body[:min(len(body), 200)], []byte("/Type /Page ")) {
			pages++
		}
		end = at
	}
	if pages == 0 {
		return errors.New("there are no pages")
	}
	return nil
}

// streamFits is true for an object without a stream, or if it is as long as it says.
func streamFits(object []byte) bool {
	head, rest, ok := bytes.Cut(object, []byte(">>\nstream\n"))
	if !ok {
		return true
	}
	i := bytes.LastIndex(head, []byte("/Length "))
	if i < 0 {
		return false
	}
	n, err := strconv.Atoi(string(bytes.TrimSpace(head[i+len("/Length "):])))
	return err == nil && n >= 0 && n <= len(rest) && bytes.HasPrefix(rest[n:], []byte("\nendstream"))
}
