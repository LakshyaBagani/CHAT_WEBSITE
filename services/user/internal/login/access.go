package login

import (
	"context"
	"errors"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/postgres"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/user"
)

// Authorize checks that the device of an access token is still logged in. The
// token itself stays valid for up to 10 minutes after a device is removed.
func (s *Service) Authorize(ctx context.Context, c user.Caller) error {
	d, err := s.DB.ActiveDevice(ctx, c.User, c.Device)
	if errors.Is(err, postgres.ErrNotFound) || err == nil && d.Kind != c.Kind {
		return user.Refuse(user.Unauthenticated, "Log in again.")
	}
	return err
}
