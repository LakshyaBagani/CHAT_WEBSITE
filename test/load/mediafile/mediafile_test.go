package mediafile

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"image"
	"image/gif"
	"image/jpeg"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"golang.org/x/image/webp"
)

// sizes are the smallest, a usual and the largest file of each format in a run.
var sizes = map[string][]int{
	JPEG:    {30 << 10, 600 << 10, 2 << 20, 8 << 20},
	PNG:     {30 << 10, 300 << 10, 2 << 20},
	WebP:    {30 << 10, 300 << 10, 2 << 20},
	Sticker: {5 << 10, 40 << 10, 128 << 10},
	GIF:     {50 << 10, 300 << 10, 600 << 10},
	MP4:     {500 << 10, 5 << 20, 15 << 20},
	Opus:    {20 << 10, 100 << 10, 500 << 10},
	PDF:     {10 << 10, 200 << 10, 2 << 20},
	Plain:   {10 << 10, 100 << 10},
}

func mustMake(t *testing.T, s Spec) *File {
	t.Helper()
	f, err := Make(s)
	if err != nil {
		t.Fatal(err)
	}
	return f
}

// W05 to W08: every format in every size opens, has nearly the size that was wanted,
// and never the same bytes twice.
func TestW05to08EveryFormatOpens(t *testing.T) {
	for format, all := range sizes {
		t.Run(format, func(t *testing.T) {
			t.Parallel()
			seen := map[[32]byte]bool{}
			for _, size := range all {
				for _, seed := range []uint64{0, 1, 2, 1 << 40, ^uint64(0)} {
					f := mustMake(t, Spec{format, size, seed})
					if err := Check(f.MIME, f.Data); err != nil {
						t.Fatalf("%d bytes, seed %d: %v", size, seed, err)
					}
					if n := len(f.Data); n > size || float64(n) < 0.98*float64(size)-400 {
						t.Errorf("%d bytes were wanted, and it has %d", size, n)
					}
					sum := sha256.Sum256(f.Data)
					if seen[sum] {
						t.Errorf("the file of seed %d with %d bytes was there before", seed, size)
					}
					seen[sum] = true
					if again := mustMake(t, Spec{format, size, seed}); !bytes.Equal(again.Data, f.Data) {
						t.Error("the same spec has made another file")
					}
					if len(f.Preview) > 8<<10 {
						t.Errorf("the preview has %d bytes", len(f.Preview))
					}
				}
			}
		})
	}
}

// W05 to W08: what was cut, renamed or changed is found.
func TestW05to08BrokenFilesAreFound(t *testing.T) {
	for format, all := range sizes {
		t.Run(format, func(t *testing.T) {
			t.Parallel()
			f := mustMake(t, Spec{format, all[1], 7})
			if format != Plain { // a part of a text is a text
				for _, n := range []int{0, 1, 10, len(f.Data) / 3, len(f.Data) / 2, len(f.Data) - 100, len(f.Data) - 1} {
					if err := Check(f.MIME, f.Data[:n]); !errors.Is(err, ErrBroken) {
						t.Errorf("cut to %d of %d bytes: %v", n, len(f.Data), err)
					}
				}
			}
			for other := range sizes {
				if o := mustMake(t, Spec{other, sizes[other][0], 7}); o.MIME != f.MIME {
					if err := Check(o.MIME, f.Data); !errors.Is(err, ErrBroken) {
						t.Errorf("it opens as %s: %v", o.MIME, err)
					}
				}
			}
			random := noise(3, all[0])
			if err := Check(f.MIME, random); !errors.Is(err, ErrBroken) {
				t.Errorf("noise opens: %v", err)
			}
		})
	}
	if err := Check("application/zip", []byte("PK")); !errors.Is(err, ErrBroken) {
		t.Errorf("an unknown kind: %v", err)
	}
}

// W05, W06, W08: a changed byte in what the formats protect is found.
func TestDamageIsFound(t *testing.T) {
	flip := func(f *File, at int) error {
		data := bytes.Clone(f.Data)
		data[at] ^= 0x55
		return Check(f.MIME, data)
	}
	for _, format := range []string{PNG, Opus} { // with checksums
		f := mustMake(t, Spec{format, 200 << 10, 7})
		for at := 50; at < len(f.Data); at += len(f.Data) / 23 {
			if err := flip(f, at); !errors.Is(err, ErrBroken) {
				t.Errorf("%s: byte %d was changed: %v", format, at, err)
			}
		}
	}
	clip := mustMake(t, Spec{MP4, 600 << 10, 7})
	for name, at := range map[string]int{
		"the place of the first piece": bytes.Index(clip.Data, []byte("stco")) + 13,
		"a length":                     bytes.Index(clip.Data, []byte("mdat")) - 3,
	} {
		if err := flip(clip, at); !errors.Is(err, ErrBroken) {
			t.Errorf("mp4: %s was changed: %v", name, err)
		}
	}
	paper := mustMake(t, Spec{PDF, 100 << 10, 7})
	if err := flip(paper, bytes.LastIndex(paper.Data, []byte("00000 n"))-3); !errors.Is(err, ErrBroken) {
		t.Errorf("pdf: a place was changed: %v", err)
	}
}

// W07: a GIF moves, and a sticker has no background.
func TestW07GIFMovesAndStickerIsTransparent(t *testing.T) {
	for _, size := range sizes[GIF] {
		all, err := gif.DecodeAll(bytes.NewReader(mustMake(t, Spec{GIF, size, 1}).Data))
		if err != nil {
			t.Fatal(err)
		}
		other := false
		for _, p := range all.Image[1:] {
			other = other || p.Rect != all.Image[0].Rect || !bytes.Equal(p.Pix, all.Image[0].Pix)
		}
		if len(all.Image) < 8 || !other || all.Delay[0] == 0 {
			t.Errorf("%d bytes: %d pictures, moving %v", size, len(all.Image), other)
		}
	}
	for _, size := range sizes[Sticker] {
		f := mustMake(t, Spec{Sticker, size, 1})
		picture, err := webp.Decode(bytes.NewReader(f.Data))
		if err != nil {
			t.Fatal(err)
		}
		_, _, _, corner := picture.At(0, 0).RGBA()
		_, _, _, middle := picture.At(f.Width/2, f.Height/2).RGBA()
		if corner != 0 || middle != 0xffff {
			t.Errorf("%d bytes: the corner has alpha %d and the middle %d", size, corner, middle)
		}
	}
}

// What a message says about a file is true.
func TestFileDescribesItself(t *testing.T) {
	for format, f := range formats {
		for _, o := range f.from {
			data, err := originals.ReadFile("originals/" + o.file)
			if err != nil {
				t.Fatal(err)
			}
			if len(data) != o.bytes {
				t.Errorf("%s has %d bytes and not %d", o.file, len(data), o.bytes)
			}
			if format != MP4 {
				c, _, err := image.DecodeConfig(bytes.NewReader(data))
				if err != nil || c.Width != o.width || c.Height != o.height {
					t.Errorf("%s: %+v, %v", o.file, c, err)
				}
			}
			if o.preview == "" {
				continue
			}
			small, err := originals.ReadFile("originals/" + o.preview + ".preview.jpg")
			if err != nil {
				t.Fatal(err)
			}
			c, err := jpeg.DecodeConfig(bytes.NewReader(small))
			if err != nil || max(c.Width, c.Height) != 40 {
				t.Errorf("the preview of %s: %+v, %v", o.file, c, err)
			}
		}
	}
	var total int64
	files, err := os.ReadDir("originals")
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range files {
		info, err := f.Info()
		if err != nil {
			t.Fatal(err)
		}
		total += info.Size()
	}
	if total > 1_500_000 {
		t.Errorf("the originals have %d bytes", total)
	}
}

func TestVoiceIsAsLongAsItSays(t *testing.T) {
	for size, want := range map[int]time.Duration{18_000: 5 * time.Second, 114_000: 30 * time.Second, 500 << 10: time.Minute} {
		f := mustMake(t, Spec{Opus, size, 5})
		packets, samples, err := readOgg(f.Data)
		if err != nil {
			t.Fatal(err)
		}
		skip := int64(binary.LittleEndian.Uint16(packets[0][10:]))
		if got := time.Duration(samples-skip) * time.Second / opusRate; f.Length != want || got != want {
			t.Errorf("%d bytes: it says %v and lasts %v, not %v", size, f.Length, got, want)
		}
	}
}

// The sums were made with seal in apps/core/src/files.ts.
func TestSealIsWhatTheAppDoes(t *testing.T) {
	key := make([]byte, KeySize)
	for i := range key {
		key[i] = byte(i)
	}
	for _, c := range []struct {
		size, sealed int
		sum          string
	}{
		{0, 16, "6a4a7a845ceec4c8dec47e1184bd2bcffbd7178dd83739a295b862ec202f9e07"},
		{1, 17, "972aa95ba98636fd6e13ba5ecdfe68c0655054370b7988c68dd19740c07b1ff0"},
		{1048560, 1048576, "f5f01b86b3f50259835c921718654c619e4e12718b9bb4d6a694c4e6f223f86d"},
		{1048561, 1048593, "ca6f8f4eb3aeb44f32ee538959237df81864f36baacd62bc56448b8284310c61"},
		{3000000, 3000048, "aefda0fd183180368af17fc3c93839eaec73a5349842e0fe6014425d40201768"},
	} {
		data := make([]byte, c.size)
		for i := range data {
			data[i] = byte(i * 7)
		}
		sealed, err := Seal(data, key)
		if err != nil {
			t.Fatal(err)
		}
		if sum := sha256.Sum256(sealed); len(sealed) != c.sealed || SealedSize(c.size) != c.sealed || hex.EncodeToString(sum[:]) != c.sum {
			t.Errorf("%d bytes: sealed %d bytes with the sum %x", c.size, len(sealed), sum)
		}
		if open, err := Open(sealed, key); err != nil || !bytes.Equal(open, data) {
			t.Errorf("%d bytes do not come back: %v", c.size, err)
		}
	}
}

func TestOpenRefusesWhatWasChanged(t *testing.T) {
	key := noise(1, KeySize)
	sealed, err := Seal(noise(2, 2<<20), key)
	if err != nil {
		t.Fatal(err)
	}
	flipped := bytes.Clone(sealed)
	flipped[1<<20] ^= 1
	for name, c := range map[string]struct{ data, key []byte }{
		"another key":         {sealed, noise(3, KeySize)},
		"a changed byte":      {flipped, key},
		"cut in a chunk":      {sealed[:len(sealed)-1], key},
		"cut between chunks":  {sealed[:1<<20], key},
		"nothing":             {nil, key},
		"chunks in new order": {append(bytes.Clone(sealed[1<<20:2<<20]), sealed[:1<<20]...), key},
	} {
		if _, err := Open(c.data, c.key); !errors.Is(err, ErrSealed) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if _, err := Open(sealed, key[:16]); err == nil {
		t.Error("a short key was taken")
	}
	if _, err := Seal(sealed, nil); err == nil {
		t.Error("no key was taken")
	}
}

func TestUnknownFormat(t *testing.T) {
	if _, err := Make(Spec{Format: "zip"}); err == nil {
		t.Error("it was made")
	}
}

// Programs that are not ours play the files. They are not everywhere.
func TestOtherProgramsPlayThem(t *testing.T) {
	probe, err := exec.LookPath("ffprobe")
	if err != nil {
		t.Skip("ffprobe is not installed")
	}
	play, err := exec.LookPath("ffmpeg")
	if err != nil {
		t.Skip("ffmpeg is not installed")
	}
	codecs := map[string]string{JPEG: "mjpeg", PNG: "png", WebP: "webp", Sticker: "webp", GIF: "gif", MP4: "h264,aac", Opus: "opus"}
	for format, want := range codecs {
		for _, size := range []int{sizes[format][0], sizes[format][1]} {
			t.Run(format+"-"+strconv.Itoa(size), func(t *testing.T) {
				t.Parallel()
				f := mustMake(t, Spec{format, size, 11})
				path := filepath.Join(t.TempDir(), f.Name)
				if err := os.WriteFile(path, f.Data, 0o600); err != nil {
					t.Fatal(err)
				}
				out, err := exec.CommandContext(t.Context(), probe, "-v", "error", "-show_entries", "stream=codec_name", "-of", "csv=p=0", path).CombinedOutput()
				if got := strings.Join(strings.Fields(string(out)), ","); err != nil || got != want {
					t.Errorf("it holds %q and not %q: %v", got, want, err)
				}
				// -v error prints each part that cannot be decoded.
				out, err = exec.CommandContext(t.Context(), play, "-v", "error", "-i", path, "-f", "null", "-").CombinedOutput()
				if err != nil || len(out) > 0 {
					t.Errorf("it does not play: %v\n%s", err, out)
				}
			})
		}
	}
	reader, err := exec.LookPath("pdftotext")
	if err != nil {
		return
	}
	f := mustMake(t, Spec{PDF, 100 << 10, 11})
	path := filepath.Join(t.TempDir(), f.Name)
	if err := os.WriteFile(path, f.Data, 0o600); err != nil {
		t.Fatal(err)
	}
	out, err := exec.CommandContext(t.Context(), reader, path, "-").CombinedOutput()
	if err != nil || !strings.Contains(string(out), "Page 1 of document 000000000000000b") || strings.Contains(string(out), "Error") {
		t.Errorf("the PDF cannot be read: %v\n%.500s", err, out)
	}
}

func BenchmarkMakeSealCheck(b *testing.B) {
	for _, format := range []string{JPEG, MP4} {
		b.Run(format, func(b *testing.B) {
			for b.Loop() {
				f, err := Make(Spec{format, 2 << 20, 3})
				if err != nil {
					b.Fatal(err)
				}
				if _, err := Seal(f.Data, make([]byte, KeySize)); err != nil {
					b.Fatal(err)
				}
				if err := Check(f.MIME, f.Data); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
