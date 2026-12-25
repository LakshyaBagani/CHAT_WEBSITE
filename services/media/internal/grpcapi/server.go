// Package grpcapi serves MediaService to the other services.
package grpcapi

import (
	"context"
	"errors"
	"log/slog"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	mediav1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/media/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/media/internal/file"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/media/internal/media"
)

var kinds = map[mediav1.FileKind]media.Kind{
	mediav1.FileKind_FILE_KIND_PHOTO:    media.Photo,
	mediav1.FileKind_FILE_KIND_VIDEO:    media.Video,
	mediav1.FileKind_FILE_KIND_VOICE:    media.Voice,
	mediav1.FileKind_FILE_KIND_DOCUMENT: media.Document,
	mediav1.FileKind_FILE_KIND_AVATAR:   media.Avatar,
}

// Server implements MediaService.
type Server struct {
	mediav1.UnimplementedMediaServiceServer
	files *file.Service
	log   *slog.Logger
}

// NewServer makes it.
func NewServer(files *file.Service, log *slog.Logger) *Server { return &Server{files: files, log: log} }

// CheckFile says whether a file is ready, of this kind and of this user.
func (s *Server) CheckFile(ctx context.Context, req *mediav1.CheckFileRequest) (*mediav1.CheckFileResponse, error) {
	id, err := media.ParseID[media.FileID](req.FileId)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, "file_id: not a UUID")
	}
	owner, err := media.ParseID[media.UserID](req.OwnerId)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, "owner_id: not a UUID")
	}
	kind, known := kinds[req.Kind]
	if !known {
		return nil, status.Error(codes.InvalidArgument, "kind: unknown")
	}
	usable, err := s.files.Check(ctx, id, owner, kind)
	if errors.Is(ctx.Err(), context.Canceled) {
		return nil, status.Error(codes.Canceled, "canceled")
	}
	if err != nil {
		s.log.ErrorContext(ctx, "gRPC call", "method", "CheckFile", "err", err)
		return nil, status.Error(codes.Unavailable, "try again")
	}
	return &mediav1.CheckFileResponse{Usable: usable}, nil
}
