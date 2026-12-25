package media

import (
	"context"
	"log/slog"
	"testing"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	mediav1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/media/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/user"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/telemetry"
)

type fakeClient struct {
	mediav1.MediaServiceClient
	usable bool
	err    error
	last   *mediav1.CheckFileRequest
}

func (f *fakeClient) CheckFile(_ context.Context, req *mediav1.CheckFileRequest, _ ...grpc.CallOption) (*mediav1.CheckFileResponse, error) {
	f.last = req
	if f.err != nil {
		return nil, f.err
	}
	return &mediav1.CheckFileResponse{Usable: f.usable}, nil
}

func TestPhotoUsable(t *testing.T) {
	tel, err := telemetry.New(t.Context(), telemetry.Options{Service: "user"}, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	for name, client := range map[string]*fakeClient{
		"usable":     {usable: true},
		"not usable": {},
		"media down": {err: status.Error(codes.Unavailable, "down")},
	} {
		t.Run(name, func(t *testing.T) {
			owner, file := user.ID{UUID: uuid.New()}, user.FileID{UUID: uuid.New()}
			usable, err := NewFiles(client, tel).PhotoUsable(t.Context(), owner, file)
			if usable != client.usable || (err != nil) != (client.err != nil) {
				t.Errorf("got %v, %v", usable, err)
			}
			if client.last.OwnerId != owner.String() || client.last.FileId != file.String() || client.last.Kind != mediav1.FileKind_FILE_KIND_AVATAR {
				t.Errorf("wrong request: %v", client.last)
			}
		})
	}
}
