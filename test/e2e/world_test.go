//go:build e2e || chaos

package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/e2e/app"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/e2e/stack"
)

const (
	slow     = 45 * time.Second // logins, which share 5 requests a second
	cleaning = 60 * time.Second
)

// Shared by all tests of a run; set in TestMain.
var (
	backend  *app.Client   // the first of all
	backends []*app.Client // one for each gateway
	pushes   *stack.Pushes
	docker   *stack.Docker
)

func TestMain(m *testing.M) { os.Exit(run(m)) }

func run(m *testing.M) int {
	// The User service sends at most 3 codes an hour to one number. So the
	// numbers of a run start where the clock points to, 140 for each second, and
	// come back only after an hour.
	nextNumber.Store(time.Now().Unix() * 140)
	ctx, cancel := context.WithCancel(context.Background())
	for _, gateway := range stack.Gateways {
		backends = append(backends, app.NewClient(gateway, stack.Origin))
	}
	backend = backends[0]
	pushes = stack.NewPushes()
	docker = &stack.Docker{}
	if _, err := backend.Do(ctx, app.Request{Method: "GET", Path: "/v1/me"}, nil); !refused(err, http.StatusUnauthorized) {
		fmt.Fprintf(os.Stderr, "The gateway does not work: %v\nStart everything with: make up\n", err)
		cancel()
		return 1
	}

	var wg sync.WaitGroup
	wg.Go(func() { pushes.Run(ctx) })
	// Ctrl-C ends the test program before its cleanups, so containers are put
	// back here.
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, os.Interrupt, syscall.SIGTERM)
	wg.Go(func() {
		select {
		case <-ctx.Done():
		case <-signals:
			fmt.Fprintln(os.Stderr, "stopped; putting the containers back")
			putBack, done := context.WithTimeout(context.Background(), 3*time.Minute)
			err := docker.Restore(putBack)
			done()
			fmt.Fprintln(os.Stderr, "containers:", err)
			os.Exit(1)
		}
	})
	code := m.Run()
	signal.Stop(signals)
	cancel()
	wg.Wait()
	return code
}

// refused reports whether err is an answer with this status and, if one is
// given, one of these codes.
func refused(err error, status int, codes ...string) bool {
	got, code := app.Status(err)
	return got == status && (len(codes) == 0 || slices.Contains(codes, code))
}

func check(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func wantRefused(t testing.TB, what string, err error, status int, codes ...string) {
	t.Helper()
	if !refused(err, status, codes...) {
		t.Errorf("%s: got %v, want HTTP %d %s", what, err, status, strings.Join(codes, " or "))
	}
}

// within returns a context for one step of a test.
func within(t testing.TB, limit time.Duration) context.Context {
	ctx, cancel := context.WithTimeout(t.Context(), limit)
	t.Cleanup(cancel)
	return ctx
}

// eventually waits for something that should happen soon.
func eventually(t testing.TB, what string, ok func() bool) {
	t.Helper()
	eventuallyIn(t, soon, what, ok)
}

func eventuallyIn(t testing.TB, limit time.Duration, what string, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(limit)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %v waiting for %s", limit, what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// person is one account with its first phone.
type person struct {
	*app.Device // the phone

	number  app.Number
	install app.Install
	deleted bool
}

var areas = []int{201, 202, 206, 212, 213, 214, 215, 216, 303, 305, 310, 312, 313, 314, 404, 407, 408, 410, 412, 414, 415, 503, 504, 512, 513,
	602, 612, 614, 615, 617, 619, 702, 703, 704, 713, 714, 716, 718, 801, 804, 808, 813, 816, 817, 818, 901, 904, 907, 913, 916, 919}

var nextNumber atomic.Int64

// newNumber makes a number with the exchange 555, which is not given to private
// people. Nothing is sent to it: the User service runs with its dev outbox.
func newNumber() app.Number {
	n := int(nextNumber.Add(1) % int64(len(areas)*10_000))
	return app.Number(fmt.Sprintf("+1%d555%04d", areas[n/10_000], n%10_000))
}

// newPerson signs up a new user, whose account is deleted when the test ends.
// Nobody else uses it. The phone is not connected yet.
func newPerson(t testing.TB) *person {
	t.Helper()
	ctx := within(t, slow)
	// People who sign up one after the other are on different servers, if there are several.
	number := newNumber()
	server := backends[nextNumber.Load()%int64(len(backends))]
	p := &person{number: number, install: app.Install{Client: server, Codes: stack.Code, InstallID: uuid.NewString()}}
	login, err := p.install.LogIn(ctx, p.number, false)
	check(t, err)
	p.Device = login.Device
	t.Cleanup(func() { p.leave(t) })
	watch(t, p.Device)
	return p
}

// watch closes a device at the end, and fails the test if the device saw
// something that the contract does not allow.
func watch(t testing.TB, d *app.Device) {
	t.Cleanup(func() {
		d.Close()
		for _, problem := range d.Problems() {
			t.Errorf("a %s saw a mistake: %s", d.Kind, problem)
		}
	})
}

// leave deletes the account, also if the test has logged out the phone.
func (p *person) leave(t testing.TB) {
	if p.deleted {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), cleaning)
	defer cancel()
	err := p.deleteAccount(ctx)
	if refused(err, http.StatusUnauthorized) || p.Ended() != "" {
		var login app.Login
		if login, err = p.install.LogIn(ctx, p.number, false); err == nil {
			p.Device = login.Device
			err = p.deleteAccount(ctx)
		}
	}
	if err != nil {
		t.Errorf("a test account is left over: %v", err)
	}
}

func (p *person) deleteAccount(ctx context.Context) error {
	return app.Persist(ctx, func() error {
		var sent struct {
			ChallengeID string `json:"challenge_id"`
		}
		if err := p.Do(ctx, "POST", "/v1/account/delete-code", nil, &sent); err != nil {
			return err
		}
		code, err := stack.Code(ctx, p.number)
		if err != nil {
			return err
		}
		err = p.Do(ctx, "DELETE", "/v1/account", map[string]any{"challenge_id": sent.ChallengeID, "code": string(code)}, nil)
		if err == nil {
			p.deleted = true
		}
		return err
	})
}

// people signs up several users and connects their phones.
func people(t testing.TB, n int) []*person {
	t.Helper()
	all := make([]*person, n)
	for i := range all { // one after the other: the login limit is shared anyway
		all[i] = newPerson(t)
		connect(t, all[i].Device)
	}
	return all
}

func pair(t testing.TB) (alice, bob *person) {
	t.Helper()
	all := people(t, 2)
	return all[0], all[1]
}

func trio(t testing.TB) (alice, bob, carol *person) {
	t.Helper()
	all := people(t, 3)
	return all[0], all[1], all[2]
}

func connect(t testing.TB, d *app.Device) {
	t.Helper()
	check(t, d.Connect(within(t, slow)))
}

// link opens a website, and lets the phone approve it with the QR code.
func link(t testing.TB, p *person) *app.Device {
	t.Helper()
	ctx := within(t, slow)
	session, err := app.StartLink(ctx, backend)
	check(t, err)
	check(t, p.Do(ctx, "POST", "/v1/link/approve", map[string]any{"qr": string(session.QR)}, nil))
	web, err := app.WaitForLink(ctx, backend, session)
	check(t, err)
	if web.UserID != p.UserID {
		t.Fatal("the website belongs to someone else")
	}
	watch(t, web)
	return web
}

// final waits for the last answer to a message.
func final(t testing.TB, m *app.Outgoing) *app.Outgoing {
	t.Helper()
	select {
	case <-m.Done():
	case <-within(t, soon).Done():
		t.Fatal("no final answer for a message")
	}
	return m
}

// send sends a message, which has to be saved.
func send(t testing.TB, d *app.Device, chat app.Chat, c app.Content) string {
	t.Helper()
	m := final(t, d.Send(chat, c))
	if m.Refused != "" {
		t.Fatalf("a message was refused: %s", m.Refused)
	}
	return m.ID
}

func say(t testing.TB, d *app.Device, chat app.Chat) string {
	t.Helper()
	return send(t, d, chat, app.Say("text "+uuid.NewString()))
}

// wantReject sends a message, which has to be refused for one of the reasons.
func wantReject(t testing.TB, d *app.Device, chat app.Chat, c app.Content, reasons ...string) {
	t.Helper()
	if m := final(t, d.Send(chat, c)); !slices.Contains(reasons, m.Refused) {
		t.Errorf("the answer is %q, want the refusal %s", m.Refused, strings.Join(reasons, " or "))
	}
}

func arrives(t testing.TB, d *app.Device, id string) app.Message {
	t.Helper()
	eventually(t, "a message to be shown", func() bool { _, ok := d.Message(id); return ok })
	m, _ := d.Message(id)
	return m
}

// read tells the server that everything of one sender up to a message was read.
func read(t testing.TB, d *app.Device, chat app.Chat, id string) {
	t.Helper()
	m := arrives(t, d, id)
	ask(t, d, "chat.read", map[string]any{"chat": chat, "read": []app.ReadUpTo{{SenderID: m.Sender, UpTo: m.Position()}}})
}

// ask sends a frame and wants an answer that is no error.
func ask(t testing.TB, d *app.Device, kind string, data any) app.Frame {
	t.Helper()
	f, err := d.Request(within(t, soon), kind, uuid.NewString(), data)
	if err != nil {
		t.Fatalf("%s: %v", kind, err)
	}
	return f
}

// ticked waits until someone has received or read a message.
func ticked(t testing.TB, d *app.Device, chat app.Chat, from, kind, id string) {
	t.Helper()
	m := arrives(t, d, id)
	eventually(t, "the tick "+kind, func() bool { return d.Ticked(chat, from, kind).Compare(m.Position()) >= 0 })
}

func shownIDs(d *app.Device, chat app.Chat, senderDevice string) []string {
	var ids []string
	for _, m := range d.Timeline(chat) {
		if senderDevice == "" || m.SenderDevice == senderDevice {
			ids = append(ids, m.ID)
		}
	}
	return ids
}

// barrier returns when a device has everything that was in its log before. from
// must be someone whose messages reach it.
func barrier(t testing.TB, from *person, d *app.Device) {
	t.Helper()
	arrives(t, d, say(t, from.Device, app.Direct(d.UserID)))
}

// group is a group as HTTP shows it.
type group struct {
	GroupID     string `json:"group_id"`
	Name        string `json:"name"`
	SendPolicy  string `json:"send_policy"`
	Version     int64  `json:"version"`
	MemberCount int    `json:"member_count"`
}

func (g group) chat() app.Chat { return app.Group(g.GroupID) }

func (g group) path(more string) string { return "/v1/groups/" + g.GroupID + more }

func newGroup(t testing.TB, admin *person, members ...*person) group {
	t.Helper()
	userIDs := make([]string, len(members))
	for i, m := range members {
		userIDs[i] = m.UserID
	}
	var g group
	check(t, admin.DoWith(within(t, slow), app.Request{
		Method: "POST", Path: "/v1/groups", Header: http.Header{"Idempotency-Key": {uuid.NewString()}},
		Body: map[string]any{"name": "Test group", "member_ids": userIDs},
	}, &g))
	if g.MemberCount != len(members)+1 {
		t.Fatalf("the group has %d members, want %d", g.MemberCount, len(members)+1)
	}
	return g
}

func do(t testing.TB, d *app.Device, method, path string, body, out any) {
	t.Helper()
	check(t, d.Do(within(t, slow), method, path, body, out))
}

func try(t testing.TB, d *app.Device, method, path string, body any) error {
	t.Helper()
	return d.Do(within(t, slow), method, path, body, nil)
}

func removeMember(t testing.TB, admin *person, g group, member *person) {
	t.Helper()
	do(t, admin.Device, "DELETE", g.path("/members/"+member.UserID), nil, nil)
}

func block(t testing.TB, d *app.Device, other *person) {
	t.Helper()
	do(t, d, "PUT", "/v1/blocks/"+other.UserID, nil, nil)
}

func unblock(t testing.TB, d *app.Device, other *person) {
	t.Helper()
	do(t, d, "DELETE", "/v1/blocks/"+other.UserID, nil, nil)
}

// data reads what a frame holds.
func data[T any](t testing.TB, f app.Frame) T {
	t.Helper()
	var v T
	if err := json.Unmarshal(f.Data, &v); err != nil {
		t.Fatalf("%s: %v", f.Type, err)
	}
	return v
}
