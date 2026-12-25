// Package file decides who may upload and download, and how long files live.
package file

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/media/internal/media"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/media/internal/metrics"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/media/internal/postgres"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/media/internal/storage"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
)

const (
	maxURLs      = 20 // in one answer
	cleanupLimit = 5 * time.Second
)

// Objects is the bucket for files: a *storage.Bucket.
type Objects interface {
	StartUpload(ctx context.Context, key string) (uploadID string, err error)
	PartURL(ctx context.Context, key, uploadID string, part int, size int64, ttl time.Duration) (logging.Secret, error)
	Parts(ctx context.Context, key, uploadID string) ([]storage.Part, error)
	Complete(ctx context.Context, key, uploadID string, parts []storage.Part) error
	Abort(ctx context.Context, key, uploadID string) error
	GetURL(ctx context.Context, key string, ttl time.Duration) (logging.Secret, error)
	Size(ctx context.Context, key string) (int64, error)
	Delete(ctx context.Context, key string) error
}

// Deps are what the service needs.
type Deps struct {
	DB      *postgres.DB
	Objects Objects
	URLTTL  time.Duration // how long an address works
	FileTTL time.Duration // how long a file can be used after it was last sent
	// UnlinkedWait protects a message that is on its way: a file goes this long
	// after its last link went, and this long after it can no longer be used.
	UnlinkedWait time.Duration
	Metrics      *metrics.Metrics
	Log          *slog.Logger
	Now          func() time.Time
}

// Service has the flows for files.
type Service struct{ Deps }

// NewService makes it.
func NewService(d Deps) *Service { return &Service{d} }

func objectKey(id media.FileID) string { return "f/" + id.String() }

var (
	errGone    = media.Refuse(media.Gone, "This file is no longer on the server.")
	errNoFile  = media.Refuse(media.NotFound, "There is no such upload.")
	errBadPart = media.Refuse(media.Invalid, "parts must have 1 to 20 numbers of parts of this file.")
)

// Start makes a file and its upload. The same key returns the first file.
func (s *Service) Start(ctx context.Context, owner media.UserID, key media.RetryKey, kind media.Kind, size int64) (media.File, error) {
	limit := kind.MaxSize()
	switch {
	case limit == 0:
		return media.File{}, media.Refuse(media.Invalid, "kind must be photo, video, voice, document or avatar.")
	case size < 1:
		return media.File{}, media.Refuse(media.Invalid, "size_bytes must be positive.")
	case size > limit:
		return media.File{}, media.Refuse(media.TooLarge, "The file is too large.")
	}
	id, err := media.NewFileID()
	if err != nil {
		return media.File{}, err
	}
	f, created, err := s.DB.CreateFile(ctx, media.File{ID: id, Owner: owner, Kind: kind, Size: size, PartSize: media.PartSize(size)}, key, s.Now())
	if err != nil {
		return media.File{}, err
	}
	if created {
		s.Metrics.Uploads.WithLabelValues(string(kind), metrics.UploadStarted).Inc()
	}
	if f.State == media.Uploading && f.UploadID == "" {
		if err := s.startUpload(ctx, f); err != nil {
			return media.File{}, err
		}
	}
	return f, nil
}

// startUpload gives a file a new upload in place of the one it has. If two
// requests do this at once, the first one counts.
func (s *Service) startUpload(ctx context.Context, f media.File) error {
	key := objectKey(f.ID)
	uploadID, err := s.Objects.StartUpload(ctx, key)
	if err != nil {
		return err
	}
	stored, err := s.DB.SetUpload(ctx, f.ID, f.UploadID, uploadID)
	if stored {
		return nil
	}
	// Nobody will use the new upload. If it was stored although there was an
	// error, the next request finds that it is over and starts another one.
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupLimit)
	defer cancel()
	if abortErr := s.Objects.Abort(cleanup, key, uploadID); abortErr != nil {
		s.Log.WarnContext(ctx, "an unused upload stays until the storage removes it", "err", abortErr)
	}
	return err
}

// own finds a file that the caller uploads. Someone else's looks like none.
func (s *Service) own(ctx context.Context, owner media.UserID, id media.FileID) (media.File, error) {
	f, err := s.DB.File(ctx, id)
	switch {
	case errors.Is(err, postgres.ErrNotFound), err == nil && f.Owner != owner:
		return f, errNoFile
	case err != nil:
		return f, err
	case f.State == media.Deleted:
		return f, errGone
	}
	return f, nil
}

// arrived returns the complete parts of an unfinished upload. If the upload is
// over, ready says that the object is there; otherwise a new upload was started
// and the app begins again.
func (s *Service) arrived(ctx context.Context, f media.File) (parts []storage.Part, ready bool, err error) {
	if f.UploadID == "" {
		return nil, false, s.startUpload(ctx, f)
	}
	parts, err = s.Objects.Parts(ctx, objectKey(f.ID), f.UploadID)
	if errors.Is(err, storage.ErrNoUpload) {
		return s.afterUpload(ctx, f)
	}
	if err != nil {
		return nil, false, err
	}
	return slices.DeleteFunc(parts, func(p storage.Part) bool {
		return p.Number < 1 || p.Number > f.PartCount() || p.Size != f.SizeOfPart(p.Number)
	}), false, nil
}

// afterUpload looks at what is left of an upload that is over: the object of an
// earlier try to complete it, or nothing.
func (s *Service) afterUpload(ctx context.Context, f media.File) (_ []storage.Part, ready bool, err error) {
	exists, err := s.objectExists(ctx, f)
	if err != nil {
		return nil, false, err
	}
	if exists {
		return nil, true, s.setReady(ctx, f)
	}
	return nil, false, s.startUpload(ctx, f)
}

func (s *Service) objectExists(ctx context.Context, f media.File) (bool, error) {
	size, err := s.Objects.Size(ctx, objectKey(f.ID))
	if errors.Is(err, storage.ErrNoObject) {
		return false, nil
	}
	return err == nil && size == f.Size, err
}

func (s *Service) setReady(ctx context.Context, f media.File) error {
	changed, err := s.DB.SetReady(ctx, f.ID)
	if err != nil {
		return err
	}
	if changed {
		s.Metrics.Uploads.WithLabelValues(string(f.Kind), metrics.UploadReady).Inc()
		s.Metrics.UploadBytes.Add(float64(f.Size))
		return nil
	}
	// Someone else was faster: another complete, or the deletion.
	_, err = s.own(ctx, f.Owner, f.ID)
	return err
}

// Uploaded tells the owner which parts have arrived.
func (s *Service) Uploaded(ctx context.Context, owner media.UserID, id media.FileID) (state media.FileState, numbers []int, err error) {
	f, err := s.own(ctx, owner, id)
	if err != nil {
		return "", nil, err
	}
	ready := f.State == media.Ready
	var parts []storage.Part
	if !ready {
		if parts, ready, err = s.arrived(ctx, f); err != nil {
			return "", nil, err
		}
	}
	if ready {
		return media.Ready, allParts(f), nil
	}
	numbers = make([]int, len(parts))
	for i, p := range parts {
		numbers[i] = p.Number
	}
	return media.Uploading, numbers, nil
}

func allParts(f media.File) []int {
	numbers := make([]int, f.PartCount())
	for i := range numbers {
		numbers[i] = i + 1
	}
	return numbers
}

// PartURL is where one part must be uploaded, with exactly this size.
type PartURL struct {
	Number int
	Size   int64
	URL    logging.Secret
}

// PartURLs signs addresses for parts of an unfinished upload.
func (s *Service) PartURLs(ctx context.Context, owner media.UserID, id media.FileID, numbers []int) ([]PartURL, error) {
	if len(numbers) == 0 || len(numbers) > maxURLs {
		return nil, errBadPart
	}
	f, err := s.own(ctx, owner, id)
	if err != nil {
		return nil, err
	}
	for _, n := range numbers {
		if n < 1 || n > f.PartCount() {
			return nil, errBadPart
		}
	}
	if f.State != media.Uploading {
		return nil, media.Refuse(media.Conflict, "The upload is complete.")
	}
	if f.UploadID == "" {
		if err := s.startUpload(ctx, f); err != nil {
			return nil, err
		}
		if f, err = s.own(ctx, owner, id); err != nil {
			return nil, err
		}
	}
	urls := make([]PartURL, len(numbers))
	for i, n := range numbers {
		size := f.SizeOfPart(n)
		u, err := s.Objects.PartURL(ctx, objectKey(id), f.UploadID, n, size, s.URLTTL)
		if err != nil {
			return nil, err
		}
		urls[i] = PartURL{Number: n, Size: size, URL: u}
	}
	return urls, nil
}

// Complete makes the file usable once all parts have arrived. It can be
// repeated, also at the same time.
func (s *Service) Complete(ctx context.Context, owner media.UserID, id media.FileID) error {
	f, err := s.own(ctx, owner, id)
	if err != nil || f.State == media.Ready {
		return err
	}
	parts, ready, err := s.arrived(ctx, f)
	if err != nil || ready {
		return err
	}
	if missing := missingParts(f, parts); len(missing) > 0 {
		return media.Missing(missing)
	}
	if err := s.Objects.Complete(ctx, objectKey(id), f.UploadID, parts); err != nil {
		// It may have worked, now or in another request.
		exists, sizeErr := s.objectExists(ctx, f)
		if sizeErr != nil || !exists {
			return errors.Join(err, sizeErr)
		}
		return s.setReady(ctx, f)
	}
	size, err := s.Objects.Size(ctx, objectKey(id))
	if err != nil {
		return err
	}
	if size != f.Size {
		return fmt.Errorf("the object has %d bytes instead of %d", size, f.Size)
	}
	return s.setReady(ctx, f)
}

// missingParts needs parts of the right size only.
func missingParts(f media.File, parts []storage.Part) []int {
	return slices.DeleteFunc(allParts(f), func(n int) bool {
		return slices.ContainsFunc(parts, func(p storage.Part) bool { return p.Number == n })
	})
}

// Download is where a file can be read.
type Download struct {
	URL       logging.Secret
	Size      int64
	ExpiresAt time.Time
}

// Download signs an address for anyone who knows the id.
func (s *Service) Download(ctx context.Context, id media.FileID) (Download, error) {
	now := s.Now()
	f, err := s.DB.File(ctx, id)
	if errors.Is(err, postgres.ErrNotFound) || err == nil && !f.Usable(now, s.FileTTL) {
		return Download{}, errGone
	}
	if err != nil {
		return Download{}, err
	}
	u, err := s.Objects.GetURL(ctx, objectKey(id), s.URLTTL)
	if err != nil {
		return Download{}, err
	}
	return Download{URL: u, Size: f.Size, ExpiresAt: now.Add(s.URLTTL)}, nil
}

// Check says whether a file can be used and belongs to the owner.
func (s *Service) Check(ctx context.Context, id media.FileID, owner media.UserID, kind media.Kind) (bool, error) {
	f, err := s.DB.File(ctx, id)
	if errors.Is(err, postgres.ErrNotFound) {
		return false, nil
	}
	return err == nil && f.Owner == owner && f.Kind == kind && f.Usable(s.Now(), s.FileTTL), err
}
