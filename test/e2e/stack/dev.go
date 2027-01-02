// Package stack is what the tests know about the local installation besides the
// gateway: the development pages on the admin ports, and the containers.
package stack

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/e2e/app"
)

// Origin is that of the website, the default of ALLOWED_ORIGINS.
const Origin = "http://localhost:3000"

// Addresses on the host, see docs/LLD.md section 11. The servers of a load test are
// somewhere else and there are many of each: then E2E_GATEWAYS and the others name all
// of them, with commas.
var (
	Gateways = addresses("E2E_GATEWAYS", "http://localhost:18080")
	Gateway  = Gateways[0]

	userAdmin          = addresses("E2E_USER_ADMINS", "http://localhost:19106")[0] // they share the codes
	notificationAdmins = addresses("E2E_NOTIFICATION_ADMINS", "http://localhost:19110")
)

// Local says whether the tests are on the computer with the containers and the keys.
// Otherwise nothing may look for them there: those would be of another installation.
func Local() bool { return os.Getenv("E2E_GATEWAYS") == "" }

func addresses(setting, local string) []string {
	if list := os.Getenv(setting); list != "" {
		return strings.Split(list, ",")
	}
	return []string{local}
}

var chatAdmins = map[string]string{
	"chat-1": "http://localhost:19101",
	"chat-2": "http://localhost:19102",
	"chat-3": "http://localhost:19103",
}

var client = &http.Client{Timeout: 2 * time.Second}

func get(ctx context.Context, address string) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, address, nil)
	if err != nil {
		return nil, errors.New("not a URL")
	}
	resp, err := client.Do(req)
	if err != nil {
		var u *url.Error
		if errors.As(err, &u) {
			err = u.Err // without the address, which can hold a phone number
		}
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		_ = resp.Body.Close()
		return nil, fmt.Errorf("status %d", resp.StatusCode)
	}
	return resp, nil
}

// Code reads the login code that would have been sent by SMS.
func Code(ctx context.Context, n app.Number) (app.Secret, error) {
	resp, err := get(ctx, userAdmin+"/dev/otp?phone="+url.QueryEscape(string(n)))
	if err != nil {
		return "", fmt.Errorf("dev outbox of User: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	var answer struct {
		Code app.Secret `json:"code"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&answer); err != nil || answer.Code == "" {
		return "", errors.New("dev outbox of User: no code")
	}
	return answer.Code, nil
}

// Push is a notification that would have gone to Google or Apple.
type Push struct {
	SentAtMS int64             `json:"sent_at_ms"`
	Platform string            `json:"platform"`
	Kind     string            `json:"kind"`
	ID       string            `json:"id"`
	Token    app.Secret        `json:"token"`
	Tag      string            `json:"tag"`
	Thread   string            `json:"thread"`
	Title    string            `json:"title"`
	Body     string            `json:"body"`
	Data     map[string]string `json:"data"`
}

type pushKey struct {
	id     string
	sentAt int64
}

// Pushes collects what the Notification service sends. Its own page keeps only
// the last 100, which is too few for tests that run side by side.
type Pushes struct {
	mu   sync.Mutex
	seen map[pushKey]bool
	all  map[app.Secret][]Push
}

// NewPushes makes an empty collection.
func NewPushes() *Pushes {
	return &Pushes{seen: map[pushKey]bool{}, all: map[app.Secret][]Push{}}
}

// Run collects until ctx ends.
func (p *Pushes) Run(ctx context.Context) {
	every := time.NewTicker(200 * time.Millisecond)
	defer every.Stop()
	for {
		for _, admin := range notificationAdmins {
			p.look(ctx, admin) // the service can be down during a failure test
		}
		select {
		case <-ctx.Done():
			return
		case <-every.C:
		}
	}
}

func (p *Pushes) look(ctx context.Context, admin string) {
	resp, err := get(ctx, admin+"/dev/pushes")
	if err != nil {
		return
	}
	defer func() { _ = resp.Body.Close() }()
	var answer struct {
		Pushes []Push `json:"pushes"`
	}
	if json.NewDecoder(resp.Body).Decode(&answer) != nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, push := range answer.Pushes {
		if key := (pushKey{push.ID, push.SentAtMS}); !p.seen[key] {
			p.seen[key] = true
			p.all[push.Token] = append(p.all[push.Token], push)
		}
	}
}

// For returns the pushes for one token, in the order of sending.
func (p *Pushes) For(token app.Secret) []Push {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]Push(nil), p.all[token]...)
}

// Masters says which Chat server is the master of each shard, from the metrics.
func Masters(ctx context.Context) map[string]string {
	masters := map[string]string{}
	for service, admin := range chatAdmins {
		resp, err := get(ctx, admin+"/metrics")
		if err != nil {
			continue // stopped or paused by a test
		}
		lines := bufio.NewScanner(resp.Body)
		for lines.Scan() {
			if rest, ok := strings.CutPrefix(lines.Text(), `chat_master{shard="`); ok {
				if shard, value, _ := strings.Cut(rest, `"} `); value == "1" {
					masters[shard] = service
				}
			}
		}
		_ = resp.Body.Close()
	}
	return masters
}
