// Package grpcapi serves GroupService to the other services.
package grpcapi

import (
	"context"
	"errors"
	"log/slog"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	groupv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/group/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/group/internal/group"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
)

const maxNames = 100

// Names reads the names of groups. Unknown and deleted ones are left out.
type Names interface {
	Names(ctx context.Context, ids []group.ID) (map[group.ID]logging.Content, error)
}

// Stays reads when somebody was a member.
type Stays interface {
	Stays(ctx context.Context, id group.ID, u group.UserID) ([]group.Stay, int64, error)
}

// Server implements GroupService.
type Server struct {
	groupv1.UnimplementedGroupServiceServer
	acl   *group.AclSync
	names Names
	stays Stays
	log   *slog.Logger
}

// NewServer makes it.
func NewServer(acl *group.AclSync, names Names, stays Stays, log *slog.Logger) *Server {
	return &Server{acl: acl, names: names, stays: stays, log: log}
}

// failure logs an error that is not the caller's and hides its details.
func (s *Server) failure(ctx context.Context, method string, err error) error {
	switch {
	case errors.Is(err, group.ErrNotFound):
		return status.Error(codes.NotFound, "no such group")
	case errors.Is(ctx.Err(), context.Canceled):
		return status.Error(codes.Canceled, "canceled")
	}
	s.log.ErrorContext(ctx, "gRPC call", "method", method, "err", err)
	return status.Error(codes.Unavailable, "try again")
}

func parseGroup(text string) (group.ID, error) {
	id, err := group.ParseID[group.ID](text)
	if err != nil {
		return id, status.Error(codes.InvalidArgument, "group_id: not a UUID")
	}
	return id, nil
}

// LoadGroupAcl answers a miss in Redis and fills it.
func (s *Server) LoadGroupAcl(ctx context.Context, req *groupv1.LoadGroupAclRequest) (*groupv1.LoadGroupAclResponse, error) {
	id, err := parseGroup(req.GroupId)
	if err != nil {
		return nil, err
	}
	loaded, err := s.acl.Load(ctx, id)
	if err != nil {
		return nil, s.failure(ctx, "LoadGroupAcl", err)
	}
	resp := &groupv1.LoadGroupAclResponse{Version: loaded.Version, SendPolicy: loaded.SendPolicy.Proto(),
		Members: make([]*groupv1.Member, len(loaded.Members))}
	for i, m := range loaded.Members {
		resp.Members[i] = &groupv1.Member{UserId: m.User.String(), Role: m.Role.Proto()}
		if s.acl.JoinTimes {
			resp.Members[i].JoinedAtMs, resp.Members[i].JoinedVersion = m.JoinedAt.UnixMilli(), m.JoinedVersion
		}
	}
	return resp, nil
}

// GetStays says when somebody was a member.
func (s *Server) GetStays(ctx context.Context, req *groupv1.GetStaysRequest) (*groupv1.GetStaysResponse, error) {
	id, err := parseGroup(req.GroupId)
	if err != nil {
		return nil, err
	}
	user, err := group.ParseID[group.UserID](req.UserId)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, "user_id: not a UUID")
	}
	stays, version, err := s.stays.Stays(ctx, id, user)
	if err != nil {
		return nil, s.failure(ctx, "GetStays", err)
	}
	resp := &groupv1.GetStaysResponse{Version: version, Stays: make([]*groupv1.Stay, len(stays))}
	for i, stay := range stays {
		resp.Stays[i] = &groupv1.Stay{JoinedVersion: stay.JoinedVersion, JoinedAtMs: stay.JoinedAt.UnixMilli(), LeftVersion: stay.LeftVersion}
		if stay.LeftVersion > 0 {
			resp.Stays[i].LeftAtMs = stay.LeftAt.UnixMilli()
		}
	}
	return resp, nil
}

// GetGroupNames returns the names of the groups that exist.
func (s *Server) GetGroupNames(ctx context.Context, req *groupv1.GetGroupNamesRequest) (*groupv1.GetGroupNamesResponse, error) {
	if len(req.GroupIds) > maxNames {
		return nil, status.Errorf(codes.InvalidArgument, "group_ids: at most %d", maxNames)
	}
	ids := make([]group.ID, len(req.GroupIds))
	for i, text := range req.GroupIds {
		var err error
		if ids[i], err = parseGroup(text); err != nil {
			return nil, err
		}
	}
	names, err := s.names.Names(ctx, ids)
	if err != nil {
		return nil, s.failure(ctx, "GetGroupNames", err)
	}
	resp := &groupv1.GetGroupNamesResponse{Names: make(map[string]string, len(names))}
	for id, name := range names {
		resp.Names[id.String()] = name.Reveal()
	}
	return resp, nil
}
