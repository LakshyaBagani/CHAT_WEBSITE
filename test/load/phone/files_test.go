package phone

import (
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"net/http"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/e2e/app"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/fake"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/fleet"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/mediafile"
)

func sealed(t *testing.T, format string, size int) (f *mediafile.File, key, closed []byte) {
	t.Helper()
	f, err := mediafile.Make(mediafile.Spec{Format: format, Bytes: size, Seed: 3})
	if err != nil {
		t.Fatal(err)
	}
	key = make([]byte, mediafile.KeySize)
	if closed, err = mediafile.Seal(f.Data, key); err != nil {
		t.Fatal(err)
	}
	return f, key, closed
}

// W05 to W08: each format goes up and down and opens again.
func TestW05to08FilesGoUpAndDown(t *testing.T) {
	s := newStreet(t, fleet.Shape{Users: 2})
	for _, c := range []struct {
		format, kind string
		size         int
	}{
		{mediafile.JPEG, "photo", 400 << 10}, {mediafile.PNG, "photo", 100 << 10}, {mediafile.WebP, "photo", 100 << 10},
		{mediafile.Sticker, "photo", 20 << 10}, {mediafile.MP4, "video", 15 << 20}, {mediafile.GIF, "document", 200 << 10},
		{mediafile.Opus, "voice", 100 << 10}, {mediafile.PDF, "document", 300 << 10}, {mediafile.Plain, "document", 30 << 10},
	} {
		t.Run(c.format, func(t *testing.T) {
			f, key, closed := sealed(t, c.format, c.size)
			up, err := s.phones[0].Store(t.Context(), uuid.New(), c.kind, closed)
			if err != nil || up.Sent != int64(len(closed)) || up.SHA256 != sha256.Sum256(closed) {
				t.Fatalf("%+v, %v", up, err)
			}
			for _, keep := range []bool{false, true} {
				down, err := s.phones[1].Fetch(t.Context(), up.ID, int64(len(closed)), keep)
				if err != nil || down.SHA256 != up.SHA256 || down.Bytes != up.Sent || (down.Data != nil) != keep {
					t.Fatalf("keep %v: %d bytes, kept %d, %v", keep, down.Bytes, len(down.Data), err)
				}
				if !keep {
					continue
				}
				plain, err := mediafile.Open(down.Data, key)
				if err != nil {
					t.Fatal(err)
				}
				if err := mediafile.Check(f.MIME, plain); err != nil {
					t.Error(err)
				}
			}
		})
	}
	if n := s.backend.Requests()["PUT storage"]; n != 10 { // the clip has two parts
		t.Errorf("%d parts were sent", n)
	}
}

// W09: an answer that is lost, at every step, never makes a second file, and no
// part is sent again that has arrived.
func TestW09LostAnswersMakeNoSecondFile(t *testing.T) {
	s := newStreet(t, fleet.Shape{Users: 2})
	s.backend.BreakStorage(fake.StorageFaults{Lose: 1})
	_, _, closed := sealed(t, mediafile.MP4, 600<<10)
	up, err := s.phones[0].Store(t.Context(), uuid.New(), "video", closed)
	if err != nil {
		t.Fatal(err)
	}
	files := s.backend.Files()
	if len(files) != 1 || files[0].ID != up.ID || !files[0].Ready || files[0].SHA256 != up.SHA256 {
		t.Errorf("the backend has %+v", files)
	}
	if n := s.backend.Requests()["PUT storage"]; n != 1 {
		t.Errorf("the part was sent %d times", n)
	}
}

// W09 and W16: what the service refuses for good is not repeated, and is no
// success.
func TestW09W16RefusedUploads(t *testing.T) {
	s := newStreet(t, fleet.Shape{Users: 2})
	for _, c := range []struct {
		name, kind string
		size       int
		status     int
		code       string
	}{
		{"an unknown kind", "sticker", 100, 400, "invalid"},
		{"nothing in it", "photo", 0, 400, "invalid"},
		{"a photo that is too large", "photo", 16<<20 + 1, 400, "too_large"},
	} {
		before := s.backend.Requests()["POST /v1/media"]
		_, err := s.phones[0].Store(t.Context(), uuid.New(), c.kind, make([]byte, c.size))
		if status, code := app.Status(err); status != c.status || code != c.code {
			t.Errorf("%s: %v", c.name, err)
		}
		if n := s.backend.Requests()["POST /v1/media"] - before; n != 1 {
			t.Errorf("%s: asked %d times", c.name, n)
		}
	}
	if n := len(s.backend.Files()); n != 0 {
		t.Errorf("there are %d files", n)
	}
	s.backend.BreakStorage(fake.StorageFaults{Refuse: 1})
	ctx, cancel := context.WithTimeout(t.Context(), 1500*time.Millisecond)
	defer cancel()
	if up, err := s.phones[0].Store(ctx, uuid.New(), "photo", []byte("x")); err == nil || up.Sent != 0 {
		t.Errorf("a storage that takes nothing: %+v, %v", up, err)
	}
	if f := s.backend.Files(); len(f) != 1 || f[0].Ready {
		t.Errorf("the files are %+v", f)
	}
	// Somebody else cannot go on with it, and the storage takes no address that it
	// has not signed.
	if status, _ := app.Status(s.phones[1].Do(t.Context(), http.MethodGet, "/v1/media/"+s.backend.Files()[0].ID+"/parts", nil, nil)); status != 404 {
		t.Errorf("somebody else sees the upload: %d", status)
	}
	if _, err := s.world.Backend.transfer(t.Context(), http.MethodGet, s.backend.URL+"/s3/"+s.backend.Files()[0].ID, nil, io.Discard); err == nil {
		t.Error("the storage gives a file without a link")
	}
}

// W09: a download that breaks off is repeated, and a file that has changed in the
// storage is found.
func TestW09BrokenDownloads(t *testing.T) {
	s := newStreet(t, fleet.Shape{Users: 2})
	_, key, closed := sealed(t, mediafile.JPEG, 100<<10)
	size := int64(len(closed))
	store := func(f fake.StorageFaults) Stored {
		s.backend.BreakStorage(f)
		up, err := s.phones[0].Store(t.Context(), uuid.New(), "photo", closed)
		if err != nil {
			t.Fatal(err)
		}
		return up
	}
	good := store(fake.StorageFaults{})
	s.backend.BreakStorage(fake.StorageFaults{Cut: 2})
	for range 2 {
		if down, err := s.phones[1].Fetch(t.Context(), good.ID, size, false); err != nil || down.SHA256 != good.SHA256 {
			t.Errorf("a download that breaks off once: %v", err)
		}
	}
	short := store(fake.StorageFaults{Short: 1})
	if _, err := s.phones[1].Fetch(t.Context(), short.ID, size, false); !errors.Is(err, ErrFile) {
		t.Errorf("a short file: %v", err)
	}
	if _, err := s.phones[1].Fetch(t.Context(), good.ID, size-1, false); !errors.Is(err, ErrFile) {
		t.Errorf("a file of another length: %v", err)
	}
	spoiled := store(fake.StorageFaults{Spoil: 1})
	down, err := s.phones[1].Fetch(t.Context(), spoiled.ID, size, true)
	if err != nil || down.SHA256 == spoiled.SHA256 {
		t.Errorf("the checksum of a changed file is right: %v", err)
	}
	if _, err := mediafile.Open(down.Data, key); !errors.Is(err, mediafile.ErrSealed) {
		t.Errorf("a changed file opens: %v", err)
	}
	s.backend.BreakStorage(fake.StorageFaults{Gone: 1})
	if _, err := s.phones[1].Fetch(t.Context(), good.ID, size, false); err == nil {
		t.Error("a file that is gone was downloaded")
	}
	s.backend.BreakStorage(fake.StorageFaults{Slow: time.Minute})
	ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()
	if _, err := s.phones[1].Fetch(ctx, good.ID, size, false); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("a slow download: %v", err)
	}
}
