// Package grpcapi serves UserService to the other services.
package grpcapi

import (
	"context"
	"errors"
	"log/slog"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	userv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/user/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/account"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/postgres"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/user"
)

const maxIDs = 1024

// Server implements UserService.
type Server struct {
	userv1.UnimplementedUserServiceServer
	db       *postgres.DB
	acl      *account.AclSync
	accounts *account.Service
	log      *slog.Logger
}

// NewServer makes it.
func NewServer(db *postgres.DB, acl *account.AclSync, accounts *account.Service, log *slog.Logger) *Server {
	return &Server{db: db, acl: acl, accounts: accounts, log: log}
}

// failure logs an error that is not the caller's and hides its details.
func (s *Server) failure(ctx context.Context, method string, err error) error {
	switch {
	case errors.Is(err, postgres.ErrNotFound):
		return status.Error(codes.NotFound, "no such user")
	case errors.Is(ctx.Err(), context.Canceled):
		return status.Error(codes.Canceled, "canceled")
	}
	s.log.ErrorContext(ctx, "gRPC call", "method", method, "err", err)
	return status.Error(codes.Unavailable, "try again")
}

func parseUser(text string) (user.ID, error) {
	id, err := user.ParseID[user.ID](text)
	if err != nil {
		return id, status.Error(codes.InvalidArgument, "user_id: not a UUID")
	}
	return id, nil
}

func parseUsers(texts []string) ([]user.ID, error) {
	if len(texts) > maxIDs {
		return nil, status.Errorf(codes.InvalidArgument, "user_ids: at most %d", maxIDs)
	}
	ids := make([]user.ID, len(texts))
	for i, text := range texts {
		var err error
		if ids[i], err = parseUser(text); err != nil {
			return nil, err
		}
	}
	return ids, nil
}

func protoState(s user.State) userv1.UserState {
	switch s {
	case user.Active:
		return userv1.UserState_USER_STATE_ACTIVE
	case user.Deleted:
		return userv1.UserState_USER_STATE_DELETED
	}
	return userv1.UserState_USER_STATE_UNSPECIFIED
}

// LoadUserAcl answers a miss in Redis and fills it.
func (s *Server) LoadUserAcl(ctx context.Context, req *userv1.LoadUserAclRequest) (*userv1.LoadUserAclResponse, error) {
	id, err := parseUser(req.UserId)
	if err != nil {
		return nil, err
	}
	acl, err := s.acl.Load(ctx, id)
	if err != nil {
		return nil, s.failure(ctx, "LoadUserAcl", err)
	}
	resp := &userv1.LoadUserAclResponse{Version: acl.Version, State: protoState(acl.State), BlockedUserIds: make([]string, len(acl.Blocked))}
	for i, blocked := range acl.Blocked {
		resp.BlockedUserIds[i] = blocked.String()
	}
	return resp, nil
}

// CheckUsers returns the state of each user that exists.
func (s *Server) CheckUsers(ctx context.Context, req *userv1.CheckUsersRequest) (*userv1.CheckUsersResponse, error) {
	ids, err := parseUsers(req.UserIds)
	if err != nil {
		return nil, err
	}
	states, err := s.db.States(ctx, ids)
	if err != nil {
		return nil, s.failure(ctx, "CheckUsers", err)
	}
	resp := &userv1.CheckUsersResponse{States: make(map[string]userv1.UserState, len(states))}
	for id, state := range states {
		resp.States[id.String()] = protoState(state)
	}
	return resp, nil
}

// GetProfiles returns the profiles of active users.
func (s *Server) GetProfiles(ctx context.Context, req *userv1.GetProfilesRequest) (*userv1.GetProfilesResponse, error) {
	ids, err := parseUsers(req.UserIds)
	if err != nil {
		return nil, err
	}
	list, err := s.accounts.ProfilesOf(ctx, ids)
	if err != nil {
		return nil, s.failure(ctx, "GetProfiles", err)
	}
	resp := &userv1.GetProfilesResponse{Profiles: make([]*userv1.Profile, len(list))}
	for i, p := range list {
		resp.Profiles[i] = &userv1.Profile{UserId: p.ID.String(), DisplayName: p.DisplayName, About: p.About}
		if p.Avatar != nil {
			resp.Profiles[i].AvatarFileId = p.Avatar.String()
		}
	}
	return resp, nil
}

// ListDevices returns the devices that are not removed, also pending ones.
func (s *Server) ListDevices(ctx context.Context, req *userv1.ListDevicesRequest) (*userv1.ListDevicesResponse, error) {
	id, err := parseUser(req.UserId)
	if err != nil {
		return nil, err
	}
	list, err := s.db.Devices(ctx, id)
	if err != nil {
		return nil, s.failure(ctx, "ListDevices", err)
	}
	resp := &userv1.ListDevicesResponse{Devices: make([]*userv1.Device, len(list))}
	for i, d := range list {
		resp.Devices[i] = &userv1.Device{DeviceId: d.ID.String(), Kind: d.Kind.Proto(), State: protoDeviceState(d.State),
			Name: d.Name, LinkedAtMs: d.CreatedAt.UnixMilli()}
	}
	return resp, nil
}

func protoDeviceState(s user.DeviceState) userv1.DeviceState {
	switch s {
	case user.DevicePending:
		return userv1.DeviceState_DEVICE_STATE_PENDING
	case user.DeviceActive:
		return userv1.DeviceState_DEVICE_STATE_ACTIVE
	case user.DeviceLoggedOut:
		return userv1.DeviceState_DEVICE_STATE_LOGGED_OUT
	case user.DeviceRemoved:
		return userv1.DeviceState_DEVICE_STATE_REMOVED
	}
	return userv1.DeviceState_DEVICE_STATE_UNSPECIFIED
}
