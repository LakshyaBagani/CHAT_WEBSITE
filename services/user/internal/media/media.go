// Package media asks the Media service about files.
package media

import (
	"context"
	"fmt"

	mediav1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/media/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/rpc"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/user"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/telemetry"
)

// Files checks files with Media.
type Files struct {
	client mediav1.MediaServiceClient
	caller *rpc.Caller
}

// NewFiles uses a connection made with telemetry.DialOptions("media").
func NewFiles(client mediav1.MediaServiceClient, t *telemetry.Telemetry) *Files {
	return &Files{client: client, caller: rpc.NewCaller("media", t)}
}

// PhotoUsable says whether the file is a finished profile photo of this user.
func (f *Files) PhotoUsable(ctx context.Context, owner user.ID, file user.FileID) (usable bool, err error) {
	req := &mediav1.CheckFileRequest{FileId: file.String(), OwnerId: owner.String(), Kind: mediav1.FileKind_FILE_KIND_AVATAR}
	err = f.caller.Do(ctx, func(ctx context.Context) error {
		resp, err := f.client.CheckFile(ctx, req)
		usable = resp.GetUsable()
		return err
	})
	if err != nil {
		return false, fmt.Errorf("check profile photo: %w", err)
	}
	return usable, nil
}
