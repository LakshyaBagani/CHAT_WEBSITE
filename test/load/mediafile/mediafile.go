// Package mediafile makes the files that test users send: pictures, clips, voice
// notes and documents that a phone can open. They are made here from a few small
// ones, so nothing comes from the internet and nobody else has rights to them.
package mediafile

import (
	"embed"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"
)

// The formats.
const (
	JPEG    = "jpeg"
	PNG     = "png"
	WebP    = "webp"
	Sticker = "sticker" // a small WebP without a background
	GIF     = "gif"     // that moves
	MP4     = "mp4"     // H.264, with sound
	Opus    = "opus"    // in Ogg
	PDF     = "pdf"
	Plain   = "text"
)

// Spec says which file to make. The same one always gives the same bytes.
type Spec struct {
	Format string `json:"format"`
	Bytes  int    `json:"bytes"` // about how large
	Seed   uint64 `json:"seed"`  // another one gives another file
}

// File is one that a phone can open.
type File struct {
	Data          []byte
	MIME, Name    string
	Width, Height int
	Length        time.Duration // of clips and voice notes
	Preview       []byte        // a tiny JPEG of pictures and clips, which is sent in the message
}

// ErrBroken means that a phone could not open a file.
var ErrBroken = errors.New("mediafile: the file is broken")

// make.sh computes these files.
//
//go:embed originals
var originals embed.FS

// original is a small file that larger ones are made of.
type original struct {
	file          string
	bytes         int
	width, height int
	length        time.Duration
	preview       string
}

// format is how files of a format are made. The originals are in order of size.
type format struct {
	mime, name string // name has a place for a number
	from       []original
	fill       func(data []byte, extra int, seed uint64) ([]byte, error)
}

var formats = map[string]format{
	JPEG: {"image/jpeg", "IMG_%04d.jpg", []original{
		{"photo-1.jpg", 18603, 800, 600, 0, "a"}, {"photo-2.jpg", 83341, 1280, 960, 0, "b"}, {"photo-3.jpg", 242925, 1536, 2048, 0, "c"},
	}, fillJPEG},
	PNG: {"image/png", "Screenshot_%04d.png", []original{
		{"screen-1.png", 4766, 540, 960, 0, "screen-1"}, {"screen-2.png", 86569, 720, 1280, 0, "screen-2"},
	}, fillPNG},
	WebP: {"image/webp", "picture-%04d.webp", []original{
		{"picture-1.webp", 17568, 800, 600, 0, "a"}, {"picture-2.webp", 62184, 1280, 960, 0, "b"},
	}, fillWebP},
	Sticker: {"image/webp", "sticker-%04d.webp", []original{
		{"sticker-1.webp", 1986, 256, 256, 0, ""}, {"sticker-2.webp", 6514, 512, 512, 0, ""},
	}, fillWebP},
	GIF: {"image/gif", "moving-%04d.gif", []original{
		{"moving-1.gif", 11981, 160, 120, 0, ""}, {"moving-2.gif", 113737, 200, 200, 0, ""},
	}, fillGIF},
	MP4: {"video/mp4", "VID_%04d.mp4", []original{
		{"clip-1.mp4", 142418, 480, 270, 4 * time.Second, "clip-1"}, {"clip-2.mp4", 288239, 360, 640, 7 * time.Second, "clip-2"},
	}, fillMP4},
}

// room is what a filling needs at least, in every format.
const room = 64

// Make makes a file. It is as large as the spec says, or a few bytes smaller; only
// if that is too little for its format it is larger.
func Make(s Spec) (*File, error) {
	number := s.Seed % 10_000
	switch s.Format {
	case Opus:
		return voice(s, fmt.Sprintf("voice-%04d.opus", number))
	case PDF:
		return &File{Data: document(s), MIME: "application/pdf", Name: fmt.Sprintf("document-%04d.pdf", number)}, nil
	case Plain:
		return &File{Data: notes(s), MIME: "text/plain", Name: fmt.Sprintf("notes-%04d.txt", number)}, nil
	}
	f, ok := formats[s.Format]
	if !ok {
		return nil, fmt.Errorf("mediafile: there is no format %q", s.Format)
	}
	from := f.pick(s)
	data, err := originals.ReadFile("originals/" + from.file)
	if err != nil {
		return nil, fmt.Errorf("mediafile: %w", err)
	}
	if data, err = f.fill(data, max(s.Bytes-len(data), room), s.Seed); err != nil {
		return nil, fmt.Errorf("mediafile: %s: %w", from.file, err)
	}
	made := &File{Data: data, MIME: f.mime, Name: fmt.Sprintf(f.name, number), Width: from.width, Height: from.height, Length: from.length}
	if from.preview != "" {
		if made.Preview, err = originals.ReadFile("originals/" + from.preview + ".preview.jpg"); err != nil {
			return nil, fmt.Errorf("mediafile: %w", err)
		}
	}
	return made, nil
}

// pick chooses between the two largest originals that fit.
func (f format) pick(s Spec) original {
	i := 0
	for i+1 < len(f.from) && f.from[i+1].bytes+room <= s.Bytes {
		i++
	}
	if i > 0 && s.Seed%2 == 0 {
		i--
	}
	return f.from[i]
}

// noise is what files are filled with. It starts with the seed, so two seeds never
// give the same.
func noise(seed uint64, n int) []byte {
	var key [32]byte
	binary.BigEndian.PutUint64(key[:], seed)
	b := make([]byte, max(n, 8))
	_, _ = rand.NewChaCha8(key).Read(b) // never fails
	binary.BigEndian.PutUint64(b, seed)
	return b
}
