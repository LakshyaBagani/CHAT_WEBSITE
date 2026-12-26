package phone

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"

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
		if _, err := p.w.Backend.transfer(ctx, http.MethodPut, links.URLs[0].URL, body); err != nil {
			return "", err
		}
	}
	return made.ID, p.Do(ctx, http.MethodPost, "/v1/media/"+made.ID+"/complete", nil, nil)
}

// Download fetches a file and throws it away.
func (p *Phone) Download(ctx context.Context, id string, size int64) error {
	var link struct {
		URL string `json:"url"`
	}
	if err := p.Do(ctx, http.MethodGet, "/v1/media/"+id+"/download", nil, &link); err != nil {
		return err
	}
	n, err := p.w.Backend.transfer(ctx, http.MethodGet, link.URL, nil)
	if err == nil && n != size {
		err = fmt.Errorf("a file has %d bytes and not %d", n, size)
	}
	return err
}

// transfer talks to the storage directly. The address holds a signature, so it
// must not get into an error.
func (b *Backend) transfer(ctx context.Context, method, address string, body []byte) (int64, error) {
	req, err := http.NewRequestWithContext(ctx, method, address, bytes.NewReader(body))
	if err != nil {
		return 0, errors.New("the storage has no valid address")
	}
	resp, err := b.files.Do(req)
	if err != nil {
		return 0, fmt.Errorf("storage: %w", errors.Unwrap(err))
	}
	defer func() { _ = resp.Body.Close() }()
	n, err := io.Copy(io.Discard, resp.Body)
	if err != nil {
		return n, fmt.Errorf("storage: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return n, fmt.Errorf("storage: %w", &app.APIError{Status: resp.StatusCode})
	}
	return n, nil
}
