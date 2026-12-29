package phone

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"slices"
	"time"

	"github.com/google/uuid"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/e2e/app"
)

// Upload stores a file, in all its parts, and returns its id. A repeated call
// with the same key goes on with the same file.
func (p *Phone) Upload(ctx context.Context, key uuid.UUID, kind string, file []byte) (string, error) {
	var made struct {
		ID       string `json:"file_id"`
		PartSize int    `json:"part_size"`
		Parts    int    `json:"part_count"`
	}
	if err := p.DoOnce(ctx, http.MethodPost, "/v1/media", key, map[string]any{"kind": kind, "size_bytes": len(file)}, &made); err != nil {
		return "", err
	}
	for part := range made.Parts {
		var links struct {
			URLs []struct {
				URL string `json:"url"`
			} `json:"urls"`
		}
		if err := p.Do(ctx, http.MethodPost, "/v1/media/"+made.ID+"/parts", map[string]any{"parts": []int{part + 1}}, &links); err != nil {
			return "", err
		}
		if len(links.URLs) != 1 {
			return "", errors.New("no address for the upload")
		}
		body := file[part*made.PartSize : min((part+1)*made.PartSize, len(file))]
		if _, err := p.w.Backend.transfer(ctx, http.MethodPut, links.URLs[0].URL, body, io.Discard); err != nil {
			return "", err
		}
	}
	return made.ID, p.Do(ctx, http.MethodPost, "/v1/media/"+made.ID+"/complete", nil, nil)
}

// Stored is a file that has arrived in the storage.
type Stored struct {
	ID     string
	SHA256 [sha256.Size]byte
	Sent   int64 // bytes, with the parts that had to be repeated
}

const (
	fileTries = 4 // as the app does
	fileWait  = 500 * time.Millisecond
)

// ErrFile means that a file came, but is not the one that was announced.
var ErrFile = errors.New("another file has come")

// errStorage is before every error of the storage itself.
var errStorage = errors.New("storage")

// Store uploads a file as the app does: it asks which parts are there, sends the
// others, and goes on with the same file if something was refused or an answer got
// lost. A key belongs to one file, so there is never a second one.
func (p *Phone) Store(ctx context.Context, key uuid.UUID, kind string, file []byte) (Stored, error) {
	done := Stored{SHA256: sha256.Sum256(file)}
	err := again(ctx, func() error { return p.store(ctx, key, kind, file, &done) })
	return done, err
}

func (p *Phone) store(ctx context.Context, key uuid.UUID, kind string, file []byte, done *Stored) error {
	var made struct {
		ID       string `json:"file_id"`
		PartSize int    `json:"part_size"`
		Parts    int    `json:"part_count"`
	}
	if err := p.DoOnce(ctx, http.MethodPost, "/v1/media", key, map[string]any{"kind": kind, "size_bytes": len(file)}, &made); err != nil {
		return err
	}
	if made.PartSize < 1 || made.Parts != (len(file)+made.PartSize-1)/made.PartSize {
		return errors.New("the parts do not fit the file")
	}
	done.ID = made.ID
	path := "/v1/media/" + made.ID
	var there struct {
		State    string `json:"state"`
		Uploaded []int  `json:"uploaded"`
	}
	if err := p.Do(ctx, http.MethodGet, path+"/parts", nil, &there); err != nil {
		return err
	}
	if there.State == "ready" {
		return nil
	}
	for part := 1; part <= made.Parts; part++ {
		if slices.Contains(there.Uploaded, part) {
			continue
		}
		var links struct {
			URLs []struct {
				URL string `json:"url"`
			} `json:"urls"`
		}
		if err := p.Do(ctx, http.MethodPost, path+"/parts", map[string]any{"parts": []int{part}}, &links); err != nil {
			return err
		}
		if len(links.URLs) != 1 {
			return errors.New("no address for the upload")
		}
		body := file[(part-1)*made.PartSize : min(part*made.PartSize, len(file))]
		if _, err := p.w.Backend.transfer(ctx, http.MethodPut, links.URLs[0].URL, body, io.Discard); err != nil {
			return err
		}
		done.Sent += int64(len(body))
	}
	return p.Do(ctx, http.MethodPost, path+"/complete", nil, nil)
}

// again does something up to fileTries times, unless the backend has understood it
// and says no.
func again(ctx context.Context, do func() error) error {
	wait := fileWait
	for try := 1; ; try++ {
		err := do()
		if err == nil || try == fileTries || final(err) || ctx.Err() != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return err
		case <-time.After(wait/2 + rand.N(wait/2+1)):
		}
		wait *= 2
	}
}

func final(err error) bool {
	if errors.Is(err, errEnded) || errors.Is(err, ErrFile) {
		return true
	}
	status, _ := app.Status(err)
	return !errors.Is(err, errStorage) && status >= 400 && status < 500 &&
		status != http.StatusConflict && status != http.StatusTooManyRequests
}

// Received is a file that was downloaded.
type Received struct {
	SHA256 [sha256.Size]byte
	Bytes  int64  // that came, with those of tries that broke off
	Data   []byte // only if it was to be kept
}

// Fetch downloads a file and works out its checksum on the way. It keeps the bytes
// only if keep is set. ErrFile means that it has another length than the message
// says.
func (p *Phone) Fetch(ctx context.Context, id string, size int64, keep bool) (Received, error) {
	var got Received
	err := again(ctx, func() error { return p.fetch(ctx, id, size, keep, &got) })
	return got, err
}

func (p *Phone) fetch(ctx context.Context, id string, size int64, keep bool, got *Received) error {
	var link struct {
		URL  string `json:"url"`
		Size int64  `json:"size_bytes"`
	}
	if err := p.Do(ctx, http.MethodGet, "/v1/media/"+id+"/download", nil, &link); err != nil {
		return err
	}
	if link.Size != size {
		return fmt.Errorf("%w: it should have %d bytes and not %d", ErrFile, link.Size, size)
	}
	sum := sha256.New()
	into, kept := io.Writer(sum), (*bytes.Buffer)(nil)
	if keep {
		kept = bytes.NewBuffer(make([]byte, 0, size))
		into = io.MultiWriter(sum, kept)
	}
	n, err := p.w.Backend.transfer(ctx, http.MethodGet, link.URL, nil, &atMost{into, size})
	got.Bytes += n
	if err != nil {
		return err
	}
	if n != size {
		return fmt.Errorf("%w: it has %d bytes and not %d", ErrFile, n, size)
	}
	sum.Sum(got.SHA256[:0])
	if keep {
		got.Data = kept.Bytes()
	}
	return nil
}

// atMost writes only so many bytes and ignores the others, so that a wrong file
// never fills the memory.
type atMost struct {
	io.Writer
	left int64
}

func (w *atMost) Write(b []byte) (int, error) {
	if part := b[:min(int64(len(b)), w.left)]; len(part) > 0 {
		w.left -= int64(len(part))
		if n, err := w.Writer.Write(part); err != nil {
			return n, err
		}
	}
	return len(b), nil
}

// Download fetches a file and throws it away.
func (p *Phone) Download(ctx context.Context, id string, size int64) error {
	var link struct {
		URL string `json:"url"`
	}
	if err := p.Do(ctx, http.MethodGet, "/v1/media/"+id+"/download", nil, &link); err != nil {
		return err
	}
	n, err := p.w.Backend.transfer(ctx, http.MethodGet, link.URL, nil, io.Discard)
	if err == nil && n != size {
		err = fmt.Errorf("a file has %d bytes and not %d", n, size)
	}
	return err
}

// transfer talks to the storage directly, and writes the answer into a writer. The
// address holds a signature, so it must not get into an error.
func (b *Backend) transfer(ctx context.Context, method, address string, body []byte, into io.Writer) (int64, error) {
	req, err := http.NewRequestWithContext(ctx, method, address, bytes.NewReader(body))
	if err != nil {
		return 0, errors.New("the storage has no valid address")
	}
	resp, err := b.files.Do(req)
	if err != nil {
		return 0, fmt.Errorf("%w: %w", errStorage, errors.Unwrap(err))
	}
	defer func() { _ = resp.Body.Close() }()
	n, err := io.Copy(into, resp.Body)
	if err != nil {
		return n, fmt.Errorf("%w: %w", errStorage, err)
	}
	if resp.StatusCode != http.StatusOK {
		return n, fmt.Errorf("%w: %w", errStorage, &app.APIError{Status: resp.StatusCode})
	}
	return n, nil
}
