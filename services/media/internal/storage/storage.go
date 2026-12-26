// Package storage makes plain S3 calls and signs addresses for the apps. The
// files themselves never pass through this service.
package storage

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/media/internal/guard"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/telemetry"
)

var (
	// ErrNoObject means that there is no such object.
	ErrNoObject = errors.New("no such object")
	// ErrNoUpload means that an upload in parts was completed or aborted.
	ErrNoUpload = errors.New("no such upload")
)

const (
	maxCalls = 64 // at the same time
	maxParts = 1000
	// The storage never learns what a file is, and a browser must never show one
	// as a page.
	contentType = "application/octet-stream"
)

var limits = guard.Limits{Try: 5 * time.Second, Total: 16 * time.Second, Tries: 3}

// Options say where the storage is.
type Options struct {
	Endpoint       string   // host:port inside the network
	PublicEndpoint *url.URL // what the apps use: the signature covers the host name
	Region         string
	AccessKey      string
	SecretKey      logging.Secret
	UseTLS         bool // for Endpoint
}

// Client is a login to the storage.
type Client struct {
	calls     *minio.Core
	signer    *minio.Client // makes no calls
	guard     *guard.Guard
	telemetry *telemetry.Telemetry
}

// Open makes the clients. It does no IO.
func Open(o Options, t *telemetry.Telemetry) (*Client, error) {
	options := func(secure bool) *minio.Options {
		return &minio.Options{
			Creds:      credentials.NewStaticV4(o.AccessKey, o.SecretKey.Reveal(), ""),
			Secure:     secure,
			Region:     o.Region, // otherwise the signer would have to ask
			MaxRetries: 1,        // the guard repeats
		}
	}
	calls, err := minio.NewCore(o.Endpoint, options(o.UseTLS))
	if err != nil {
		return nil, fmt.Errorf("storage: %w", err)
	}
	signer, err := minio.New(o.PublicEndpoint.Host, options(o.PublicEndpoint.Scheme == "https"))
	if err != nil {
		return nil, fmt.Errorf("storage: public address: %w", err)
	}
	return &Client{calls: calls, signer: signer, telemetry: t,
		guard: guard.New("storage", maxCalls, isTemporary, t.SetBreaker)}, nil
}

// Bucket is one bucket.
type Bucket struct {
	*Client
	name string
}

// Bucket gives access to a bucket that exists.
func (c *Client) Bucket(name string) *Bucket { return &Bucket{Client: c, name: name} }

// Part is a part that has arrived.
type Part struct {
	Number int
	Size   int64
	ETag   string
}

// StartUpload starts an upload in parts.
func (b *Bucket) StartUpload(ctx context.Context, key string) (uploadID string, err error) {
	err = b.do(ctx, "start_upload", func(ctx context.Context) (err error) {
		uploadID, err = b.calls.NewMultipartUpload(ctx, b.name, key, minio.PutObjectOptions{ContentType: contentType})
		return err
	})
	return uploadID, err
}

// PartURL signs the address for one part. The storage refuses any other size.
func (b *Bucket) PartURL(ctx context.Context, key, uploadID string, part int, size int64, ttl time.Duration) (logging.Secret, error) {
	return b.sign(ctx, http.MethodPut, key, ttl,
		url.Values{"uploadId": {uploadID}, "partNumber": {strconv.Itoa(part)}}, size)
}

// PutURL signs the address for a whole object of exactly this size.
func (b *Bucket) PutURL(ctx context.Context, key string, size int64, ttl time.Duration) (logging.Secret, error) {
	return b.sign(ctx, http.MethodPut, key, ttl, nil, size)
}

// GetURL signs the address for a download, whole or in ranges.
func (b *Bucket) GetURL(ctx context.Context, key string, ttl time.Duration) (logging.Secret, error) {
	return b.sign(ctx, http.MethodGet, key, ttl, url.Values{"response-content-type": {contentType}}, 0)
}

// sign makes no call. A size above 0 becomes part of the signature.
func (b *Bucket) sign(ctx context.Context, method, key string, ttl time.Duration, query url.Values, size int64) (logging.Secret, error) {
	var header http.Header
	if size > 0 {
		header = http.Header{"Content-Length": {strconv.FormatInt(size, 10)}}
	}
	u, err := b.signer.PresignHeader(ctx, method, b.name, key, ttl, query, header)
	if err != nil {
		return logging.Secret{}, fmt.Errorf("storage: sign: %w", withoutAddress(err))
	}
	return logging.NewSecret(u.String()), nil
}

// Parts lists what has arrived, in the order of the numbers. ErrNoUpload if the
// upload is over.
func (b *Bucket) Parts(ctx context.Context, key, uploadID string) (parts []Part, err error) {
	err = b.do(ctx, "list_parts", func(ctx context.Context) error {
		parts = nil
		for after := 0; ; {
			page, err := b.calls.ListObjectParts(ctx, b.name, key, uploadID, after, maxParts)
			if err != nil {
				return err
			}
			for _, p := range page.ObjectParts {
				parts = append(parts, Part{Number: p.PartNumber, Size: p.Size, ETag: p.ETag})
			}
			if !page.IsTruncated || page.NextPartNumberMarker <= after {
				return nil
			}
			after = page.NextPartNumberMarker
		}
	})
	return parts, err
}

// Complete makes one object of the parts. ErrNoUpload if the upload is over,
// also because an earlier try worked: then the object exists.
func (b *Bucket) Complete(ctx context.Context, key, uploadID string, parts []Part) error {
	list := make([]minio.CompletePart, len(parts))
	for i, p := range parts {
		list[i] = minio.CompletePart{PartNumber: p.Number, ETag: p.ETag}
	}
	return b.do(ctx, "complete_upload", func(ctx context.Context) error {
		_, err := b.calls.CompleteMultipartUpload(ctx, b.name, key, uploadID, list, minio.PutObjectOptions{})
		return err
	})
}

// Abort ends an upload and deletes its parts. No error if it is over.
func (b *Bucket) Abort(ctx context.Context, key, uploadID string) error {
	err := b.do(ctx, "abort_upload", func(ctx context.Context) error {
		return b.calls.AbortMultipartUpload(ctx, b.name, key, uploadID)
	})
	if errors.Is(err, ErrNoUpload) {
		return nil
	}
	return err
}

// Size asks how large an object is. ErrNoObject if there is none.
func (b *Bucket) Size(ctx context.Context, key string) (size int64, err error) {
	err = b.do(ctx, "size", func(ctx context.Context) error {
		info, err := b.calls.StatObject(ctx, b.name, key, minio.StatObjectOptions{})
		size = info.Size
		return err
	})
	return size, err
}

// Delete removes an object. No error if it is gone.
func (b *Bucket) Delete(ctx context.Context, key string) error {
	return b.do(ctx, "delete", func(ctx context.Context) error {
		return b.calls.RemoveObject(ctx, b.name, key, minio.RemoveObjectOptions{})
	})
}

func (b *Bucket) do(ctx context.Context, operation string, call func(context.Context) error) error {
	err := b.guard.Do(ctx, limits, func(ctx context.Context) error {
		done := b.telemetry.Dependency(ctx, "storage", operation)
		err := translate(call(ctx))
		if isAnswer(err) {
			done(nil)
		} else {
			done(err)
		}
		return err
	})
	if err != nil {
		return fmt.Errorf("storage: %s: %w", operation, err)
	}
	return nil
}

func isAnswer(err error) bool { return errors.Is(err, ErrNoObject) || errors.Is(err, ErrNoUpload) }

func translate(err error) error {
	switch minio.ToErrorResponse(err).Code {
	case "NoSuchKey":
		return ErrNoObject
	case "NoSuchUpload":
		return ErrNoUpload
	}
	return withoutAddress(err)
}

// withoutAddress removes the address from the errors of the HTTP client: it
// contains the file id, which is the permission to download.
func withoutAddress(err error) error {
	var urlErr *url.Error
	if errors.As(err, &urlErr) {
		return urlErr.Err
	}
	return err
}

// isTemporary is true for no answer, "slow down" and faults of the server.
func isTemporary(err error) bool {
	if isAnswer(err) {
		return false
	}
	var answer minio.ErrorResponse
	if errors.As(err, &answer) {
		return answer.StatusCode >= 500 || answer.StatusCode == http.StatusTooManyRequests
	}
	return true
}
