//go:build integration

// Package integration tests the whole service through its HTTP API, with a real
// PostgreSQL, Redis and Kafka, and with stand-ins for Chat and the SMS provider.
package integration

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/redis/go-redis/v9"
	"google.golang.org/protobuf/proto"

	userv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/user/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/account"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/device"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/grpcapi"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/httpapi"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/login"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/metrics"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/postgres"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/redisstore"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/user"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/telemetry"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/testkit"
)

// servers are shared by all tests. Each test has its own database, and new ids
// in Redis and Kafka.
type servers struct {
	postgres  string // DSN of the server's first database
	redis     string
	kafka     string
	telemetry *telemetry.Telemetry
	keysDir   string
	databases atomic.Int64
}

// databaseDSN is the address of another database on the same server.
func (s *servers) databaseDSN(name string) string {
	return strings.Replace(s.postgres, "/test?", "/"+name+"?", 1)
}

func (s *servers) createDatabase(t *testing.T, query string) {
	t.Helper()
	conn, err := pgx.Connect(t.Context(), s.postgres)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(context.WithoutCancel(t.Context()))
	if _, err := conn.Exec(t.Context(), query); err != nil {
		t.Fatal(err)
	}
}

func startServers(t *testing.T) *servers {
	s := &servers{keysDir: t.TempDir()}
	var wg sync.WaitGroup // testkit's Fatal ends only its goroutine; the checks below notice
	wg.Go(func() { s.postgres = testkit.Postgres(t) })
	wg.Go(func() { s.redis = testkit.Redis(t) })
	wg.Go(func() { s.kafka = testkit.Kafka(t) })
	wg.Wait()
	if t.Failed() {
		t.FailNow()
	}
	s.createDatabase(t, `CREATE DATABASE template_user`)
	for range 2 { // the second run finds nothing to do
		if err := postgres.Migrate(t.Context(), s.databaseDSN("template_user")); err != nil {
			t.Fatal(err)
		}
	}
	writeKey(t, s.keysDir)
	var err error
	if s.telemetry, err = telemetry.New(t.Context(), telemetry.Options{Service: "user"}, slog.New(slog.DiscardHandler)); err != nil {
		t.Fatal(err)
	}
	return s
}

func writeKey(t *testing.T, dir string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	private, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	public, err := x509.MarshalPKIXPublicKey(&key.PublicKey)
	if err != nil {
		t.Fatal(err)
	}
	for name, block := range map[string]*pem.Block{
		"k1.pem":     {Type: "PRIVATE KEY", Bytes: private},
		"k1.pub.pem": {Type: "PUBLIC KEY", Bytes: public},
	} {
		if err := os.WriteFile(filepath.Join(dir, name), pem.EncodeToMemory(block), 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

var errDown = errors.New("is down")

// phoneNetwork is a stand-in for the SMS provider.
type phoneNetwork struct {
	mu   sync.Mutex
	last map[string]string
	down bool
}

var sixDigits = regexp.MustCompile(`\b\d{6}\b`)

func (p *phoneNetwork) Send(_ context.Context, to user.Number, text string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.down {
		return errDown
	}
	p.last[to.Reveal()] = sixDigits.FindString(text)
	return nil
}

func (p *phoneNetwork) setDown(down bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.down = down
}

func (p *phoneNetwork) code(phone string) string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.last[phone]
}

type registration struct {
	user    user.ID
	device  user.DeviceID
	kind    user.DeviceKind
	inherit *user.DeviceID
}

// fakeChat is a stand-in for the Chat service.
type fakeChat struct {
	mu    sync.Mutex
	calls []registration
	down  bool
	after func() // runs after a successful call, for example to stop the caller
}

func (c *fakeChat) RegisterDevice(_ context.Context, u user.ID, d user.DeviceID, k user.DeviceKind, inherit *user.DeviceID) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.down {
		return errDown
	}
	c.calls = append(c.calls, registration{u, d, k, inherit})
	if c.after != nil {
		c.after()
	}
	return nil
}

func (c *fakeChat) set(down bool, after func()) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.down, c.after = down, after
}

func (c *fakeChat) last() registration {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.calls[len(c.calls)-1]
}

// fakeFiles is Media: every file is a usable photo, except the ones named here.
type fakeFiles struct {
	unusable sync.Map // user.FileID
	down     atomic.Bool
}

func (f *fakeFiles) PhotoUsable(_ context.Context, _ user.ID, file user.FileID) (bool, error) {
	if f.down.Load() {
		return false, errDown
	}
	_, bad := f.unusable.Load(file)
	return !bad, nil
}

// flakyRedis is the real store with a switch.
type flakyRedis struct {
	*redisstore.Store
	down   atomic.Bool
	before atomic.Pointer[func()] // runs once, just before the next list is written
	lost   atomic.Bool            // the next list is written, but the answer is lost
}

func (f *flakyRedis) PutAcl(ctx context.Context, acl user.Acl) error {
	if f.down.Load() {
		return errDown
	}
	if before := f.before.Swap(nil); before != nil {
		(*before)()
		if err := f.Store.PutAcl(ctx, acl); err != nil {
			return err
		}
		if f.lost.Swap(false) {
			return errDown
		}
		return nil
	}
	return f.Store.PutAcl(ctx, acl)
}

func (f *flakyRedis) ApproveLink(ctx context.Context, id user.LinkID, u user.ID, d user.DeviceID) error {
	if f.down.Load() {
		return errDown
	}
	return f.Store.ApproveLink(ctx, id, u, d)
}

// syncBuffer collects the logs of all goroutines.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// env is one running service.
type env struct {
	*servers
	dsn     string
	db      *postgres.DB
	sql     *pgx.Conn // for looking at rows; only for the test's own goroutine
	redis   *flakyRedis
	raw     *redis.Client
	clock   *testkit.Clock
	sms     *phoneNetwork
	chat    *fakeChat
	files   *fakeFiles
	metrics *metrics.Metrics
	acl     *account.AclSync
	codes   *login.Codes
	logins  *login.Service
	devices *device.Service
	rpc     *grpcapi.Server
	http    http.Handler
	log     *slog.Logger

	mu      sync.Mutex
	secrets []string // must never be in the logs
	onEvent func()
}

const contactLimit = 5000

func (s *servers) newEnv(t *testing.T) *env {
	t.Helper()
	name := fmt.Sprintf("user_%d", s.databases.Add(1))
	s.createDatabase(t, "CREATE DATABASE "+name+" TEMPLATE template_user")
	e := &env{servers: s, dsn: s.databaseDSN(name), clock: testkit.NewClock(time.Now()),
		sms: &phoneNetwork{last: map[string]string{}}, chat: &fakeChat{}, files: &fakeFiles{}}

	// Everything that is logged at any level must be free of secrets.
	logs := &syncBuffer{}
	e.log = logging.New(logs, logging.Options{Service: "user", Level: slog.LevelDebug})
	t.Cleanup(func() {
		out := logs.String()
		e.mu.Lock()
		defer e.mu.Unlock()
		for _, secret := range e.secrets {
			if strings.Contains(out, secret) {
				t.Errorf("a phone number, code or token was logged:\n%s", out)
				return
			}
		}
	})

	var err error
	if e.db, err = postgres.Open(e.dsn, s.telemetry, func([]*userv1.UserEvent) {
		if e.onEvent != nil {
			e.onEvent()
		}
	}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(e.db.Close)
	if e.sql, err = pgx.Connect(t.Context(), e.dsn); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = e.sql.Close(context.Background()) })
	e.redis = &flakyRedis{Store: redisstore.Open(redisstore.Options{Addr: s.redis}, s.telemetry)}
	t.Cleanup(func() { _ = e.redis.Close() })
	e.raw = redis.NewClient(&redis.Options{Addr: s.redis})
	t.Cleanup(func() { _ = e.raw.Close() })

	e.metrics = metrics.New(noRegistry{})
	secret := logging.NewSecret(strings.Repeat("test-key", 4))
	keys, err := login.LoadKeys(s.keysDir, 10*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	e.acl = account.NewAclSync(e.db, e.redis, e.metrics, e.log)
	e.codes = login.NewCodes(login.CodesDeps{DB: e.db, SMS: e.sms, Pepper: secret, Metrics: e.metrics, Now: e.clock.Now})
	sessions := login.NewSessions(keys, secret)
	e.logins = login.NewService(login.Deps{DB: e.db, Codes: e.codes, Sessions: sessions, Chat: e.chat, Acl: e.acl,
		Metrics: e.metrics, Log: e.log, Now: e.clock.Now})
	e.devices = device.NewService(device.Deps{DB: e.db, Links: e.redis, Chat: e.chat, Sessions: sessions, Now: e.clock.Now})
	accounts := account.NewService(account.Deps{DB: e.db, Acl: e.acl, Profiles: e.redis.Store, Codes: e.codes, Files: e.files,
		ContactsPerDay: contactLimit, Metrics: e.metrics, Log: e.log, Now: e.clock.Now})
	e.rpc = grpcapi.NewServer(e.db, e.acl, accounts, e.log)
	stopping := make(chan struct{})
	close(stopping) // a wait for the phone answers at once
	e.http = s.telemetry.WrapHTTP(httpapi.New(httpapi.Deps{Login: e.logins, Codes: e.codes, Keys: keys, Devices: e.devices,
		Accounts: accounts, CookieSecure: true, Log: e.log, Stopping: stopping}))
	return e
}

func (e *env) secret(values ...string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, v := range values {
		if v != "" {
			e.secrets = append(e.secrets, v)
		}
	}
}

// reply is an answer of the HTTP API.
type reply struct {
	Status  int
	Body    map[string]any
	Header  http.Header
	Cookies map[string]*http.Cookie
}

// code is the error code, or "".
func (r reply) code() string {
	e, _ := r.Body["error"].(map[string]any)
	code, _ := e["code"].(string)
	return code
}

func (r reply) errorField(name string) any {
	e, _ := r.Body["error"].(map[string]any)
	return e[name]
}

func (r reply) text(name string) string {
	s, _ := r.Body[name].(string)
	return s
}

func (r reply) String() string { return fmt.Sprintf("status %d, error %q", r.Status, r.code()) }

func (r reply) want(t *testing.T, status int, code string) reply {
	t.Helper()
	if r.Status != status || r.code() != code {
		t.Fatalf("got %v, want status %d, error %q", r, status, code)
	}
	return r
}

// send makes one request. body is encoded as JSON unless it is nil.
func (e *env) send(method, path string, header http.Header, body any) reply {
	var content bytes.Buffer
	if body != nil {
		if err := json.NewEncoder(&content).Encode(body); err != nil {
			panic(err)
		}
	}
	r := httptest.NewRequest(method, path, &content)
	for name, values := range header {
		r.Header[name] = values
	}
	w := httptest.NewRecorder()
	e.http.ServeHTTP(w, r)
	answer := reply{Status: w.Code, Header: w.Header(), Cookies: map[string]*http.Cookie{}}
	if w.Body.Len() > 0 {
		if err := json.Unmarshal(w.Body.Bytes(), &answer.Body); err != nil {
			panic(fmt.Sprintf("%s %s: body is not JSON", method, path))
		}
	}
	for _, c := range w.Result().Cookies() {
		answer.Cookies[c.Name] = c
	}
	return answer
}

type dict = map[string]any

// client is one device. as holds what the gateway takes from its access token.
type client struct {
	e       *env
	phone   string
	install string
	user    string
	device  string
	kind    string
	refresh string
}

var phoneCounter atomic.Int64

func (e *env) newPhone() *client {
	phone := fmt.Sprintf("+9198%08d", 10_000_000+phoneCounter.Add(1))
	e.secret(phone, phone[3:])
	return &client{e: e, phone: phone, install: uuid.NewString(), kind: "phone"}
}

// again is the same person with another phone.
func (c *client) again() *client {
	return &client{e: c.e, phone: c.phone, install: uuid.NewString(), kind: "phone"}
}

func (c *client) header() http.Header {
	return http.Header{"X-User-Id": {c.user}, "X-Device-Id": {c.device}, "X-Device-Kind": {c.kind}}
}

func (c *client) send(method, path string, body any) reply {
	return c.e.send(method, path, c.header(), body)
}

func (c *client) askCode() reply {
	r := c.e.send("POST", "/v1/auth/otp", nil, dict{"phone": c.phone, "install_id": c.install})
	c.e.secret(c.e.sms.code(c.phone))
	return r
}

func (c *client) verify(challenge, code string, keepOld bool) reply {
	r := c.e.send("POST", "/v1/auth/verify", nil, dict{"challenge_id": challenge, "install_id": c.install, "code": code,
		"device_name": "Test phone", "keep_old_phone": keepOld})
	c.e.secret(r.text("access_token"), r.text("refresh_token"))
	return r
}

func (c *client) take(r reply) {
	c.user, c.device, c.refresh = r.text("user_id"), r.text("device_id"), r.text("refresh_token")
}

func (c *client) login(t *testing.T, keepOld bool) reply {
	t.Helper()
	challenge := c.askCode().want(t, 202, "").text("challenge_id")
	r := c.verify(challenge, c.e.sms.code(c.phone), keepOld).want(t, 200, "")
	c.take(r)
	return r
}

func (e *env) newUser(t *testing.T) *client {
	t.Helper()
	c := e.newPhone()
	c.login(t, false)
	return c
}

func (c *client) refreshWith(token string) reply {
	var r reply
	if c.kind == "web" {
		r = c.e.send("POST", "/v1/auth/refresh", http.Header{"Cookie": {"chat_rt=" + token}}, nil)
	} else {
		r = c.e.send("POST", "/v1/auth/refresh", nil, dict{"refresh_token": token})
	}
	c.e.secret(r.text("access_token"), r.text("refresh_token"))
	if cookie := r.Cookies["chat_rt"]; cookie != nil {
		c.e.secret(cookie.Value)
	}
	return r
}

// website is a browser that shows a link code.
type website struct {
	client
	link, secret, code, qr string
}

func (e *env) newWebsite(t *testing.T) *website {
	t.Helper()
	r := e.send("POST", "/v1/link/sessions", nil, dict{"device_name": "Browser"}).want(t, 201, "")
	w := &website{client: client{e: e, kind: "web"}, link: r.text("link_id"), secret: r.text("secret"), code: r.text("code"), qr: r.text("qr")}
	e.secret(w.secret, w.code)
	return w
}

func (w *website) poll() reply {
	r := w.e.send("GET", "/v1/link/sessions/"+w.link, http.Header{"X-Link-Secret": {w.secret}}, nil)
	w.e.secret(r.text("access_token"))
	if cookie := r.Cookies["chat_rt"]; cookie != nil {
		w.user, w.device, w.refresh = r.text("user_id"), r.text("device_id"), cookie.Value
		w.e.secret(cookie.Value)
	}
	return r
}

func (c *client) approve(w *website) reply {
	return c.send("POST", "/v1/link/approve", dict{"code": w.code})
}

func (c *client) linkWebsite(t *testing.T) *website {
	t.Helper()
	w := c.e.newWebsite(t)
	c.approve(w).want(t, 200, "")
	w.poll().want(t, 200, "")
	return w
}

// events reads and empties the outbox.
func (e *env) events(t *testing.T) []*userv1.UserEvent {
	t.Helper()
	rows, err := e.sql.Query(t.Context(), `WITH gone AS (DELETE FROM outbox RETURNING id, payload) SELECT payload FROM gone ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	payloads, err := pgx.CollectRows(rows, pgx.RowTo[[]byte])
	if err != nil {
		t.Fatal(err)
	}
	list := make([]*userv1.UserEvent, len(payloads))
	for i, payload := range payloads {
		list[i] = &userv1.UserEvent{}
		if err := proto.Unmarshal(payload, list[i]); err != nil {
			t.Fatal(err)
		}
	}
	return list
}

// describe shortens events to "device_removed <device> <reason>" and so on.
func describe(list []*userv1.UserEvent) []string {
	out := make([]string, len(list))
	for i, event := range list {
		switch c := event.Change.(type) {
		case *userv1.UserEvent_DeviceLinked:
			out[i] = "linked " + c.DeviceLinked.DeviceId
		case *userv1.UserEvent_DeviceLoggedOut:
			out[i] = "logged_out " + c.DeviceLoggedOut.DeviceId
		case *userv1.UserEvent_DeviceRemoved:
			out[i] = "removed " + c.DeviceRemoved.DeviceId + " " +
				strings.ToLower(strings.TrimPrefix(c.DeviceRemoved.Reason.String(), "DEVICE_REMOVED_REASON_"))
		case *userv1.UserEvent_ProfileChanged:
			out[i] = "profile"
		case *userv1.UserEvent_BlocksChanged:
			out[i] = "blocks"
		case *userv1.UserEvent_UserDeleted:
			out[i] = "deleted"
		}
	}
	return out
}

func query[T any](t *testing.T, e *env, sql string, args ...any) T {
	t.Helper()
	var value T
	if err := e.sql.QueryRow(t.Context(), sql, args...).Scan(&value); err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
	return value
}

func same[T comparable](t *testing.T, what string, got, want T) {
	t.Helper()
	if got != want {
		t.Fatalf("%s = %v, want %v", what, got, want)
	}
}

func mustID[T user.AnyID](t *testing.T, text string) T {
	t.Helper()
	id, err := user.ParseID[T](text)
	if err != nil {
		t.Fatal(err)
	}
	return id
}
