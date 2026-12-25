// Package users asks the User service about accounts.
package users

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	userv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/user/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/group/internal/breaker"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/group/internal/group"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/telemetry"
)

const (
	tryLimit  = 500 * time.Millisecond
	callLimit = 2 * time.Second
	maxTries  = 3
	firstWait = 50 * time.Millisecond
	maxCalls  = 256 // at the same time
)

// Client calls UserService.
type Client struct {
	client  userv1.UserServiceClient
	breaker *breaker.Breaker
	slots   chan struct{}
}

// NewClient uses a connection made with telemetry.DialOptions("user").
func NewClient(client userv1.UserServiceClient, t *telemetry.Telemetry) *Client {
	return &Client{
		client:  client,
		breaker: breaker.New("user", isTemporary, t.SetBreaker),
		slots:   make(chan struct{}, maxCalls),
	}
}

// CheckUsers returns the state of each account. Unknown ones are left out.
func (c *Client) CheckUsers(ctx context.Context, ids []group.UserID) (map[group.UserID]group.AccountState, error) {
	req := &userv1.CheckUsersRequest{UserIds: make([]string, len(ids))}
	for i, id := range ids {
		req.UserIds[i] = id.String()
	}
	resp, err := c.checkUsers(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("check users: %w", err)
	}
	states := make(map[group.UserID]group.AccountState, len(resp.States))
	for text, state := range resp.States {
		id, err := group.ParseID[group.UserID](text)
		if err != nil {
			return nil, fmt.Errorf("check users: answer: %w", err)
		}
		switch state {
		case userv1.UserState_USER_STATE_ACTIVE:
			states[id] = group.AccountActive
		case userv1.UserState_USER_STATE_DELETED:
			states[id] = group.AccountDeleted
		}
	}
	return states, nil
}

func (c *Client) checkUsers(ctx context.Context, req *userv1.CheckUsersRequest) (resp *userv1.CheckUsersResponse, err error) {
	ctx, cancel := context.WithTimeout(ctx, callLimit)
	defer cancel()
	select {
	case c.slots <- struct{}{}:
		defer func() { <-c.slots }()
	case <-ctx.Done():
		return nil, fmt.Errorf("too many calls: %w", ctx.Err())
	}
	wait := firstWait
	for try := 1; ; try++ {
		err := c.breaker.Do(func() (err error) {
			ctx, cancel := context.WithTimeout(ctx, tryLimit)
			defer cancel()
			resp, err = c.client.CheckUsers(ctx, req)
			return err
		})
		if err == nil {
			return resp, nil
		}
		if try == maxTries || !isTemporary(err) {
			return nil, err
		}
		select {
		case <-time.After(wait/2 + rand.N(wait/2)):
			wait *= 2
		case <-ctx.Done():
			return nil, errors.Join(err, ctx.Err())
		}
	}
}

// isTemporary is false for an open breaker, which has no gRPC status.
func isTemporary(err error) bool {
	switch status.Code(err) {
	case codes.Unavailable, codes.DeadlineExceeded, codes.ResourceExhausted:
		return true
	}
	return false
}
