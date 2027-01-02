//go:build integration

// Package integration tests the whole service through its HTTP API, with a real
// PostgreSQL, Redis and Kafka, and with a stand-in for the User service.
package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/redis/go-redis/v9"
	"google.golang.org/protobuf/proto"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/group/internal/group"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/group/internal/grpcapi"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/group/internal/httpapi"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/group/internal/metrics"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/group/internal/postgres"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/group/internal/redisstore"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/telemetry"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/testkit"
)

// servers are shared by all tests. Each test has its own database, and new ids
// in Redis and Kafka.
type servers struct {
	postgres  string // DSN of the server's first database
	redis     string
	standby   string // follows redis when a test says so
	kafka     string
	telemetry *telemetry.Telemetry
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
	s := &servers{}
	var wg sync.WaitGroup // testkit's Fatal ends only its goroutine; the checks below notice
	wg.Go(func() { s.postgres = testkit.Postgres(t) })
	wg.Go(func() { s.redis = testkit.Redis(t) })
	wg.Go(func() { s.standby = testkit.Redis(t) })
	wg.Go(func() { s.kafka = testkit.Kafka(t) })
	wg.Wait()
	if t.Failed() {
		t.FailNow()
	}
	s.createDatabase(t, `CREATE DATABASE template_group`)
	for range 2 { // the second run finds nothing to do
		if err := postgres.Migrate(t.Context(), s.databaseDSN("template_group")); err != nil {
			t.Fatal(err)
		}
	}
	var err error
	if s.telemetry, err = telemetry.New(t.Context(), telemetry.Options{Service: "group"}, slog.New(slog.DiscardHandler)); err != nil {
		t.Fatal(err)
	}
	return s
}

var errDown = errors.New("is down")

// accounts is a stand-in for the User service. Everyone is active unless the
// test says otherwise.
type accounts struct {
	mu     sync.Mutex
	down   bool
	states map[group.UserID]group.AccountState
}

func (a *accounts) CheckUsers(_ context.Context, ids []group.UserID) (map[group.UserID]group.AccountState, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.down {
		return nil, errDown
	}
	if len(ids) > group.CheckAtOnce {
		return nil, errors.New("too many ids")
	}
	states := make(map[group.UserID]group.AccountState, len(ids))
	for _, id := range ids {
		if state, told := a.states[id]; !told {
			states[id] = group.AccountActive
		} else if state != group.AccountUnknown {
			states[id] = state
		}
	}
	return states, nil
}

func (a *accounts) set(t *testing.T, u string, state group.AccountState) {
	id := mustID[group.UserID](t, u)
	a.mu.Lock()
	defer a.mu.Unlock()
	a.states[id] = state
}

// flakyRedis is the real store with a switch.
type flakyRedis struct {
	*redisstore.Store
	down atomic.Bool
}

func (f *flakyRedis) PutAcl(ctx context.Context, acl group.Acl) (bool, error) {
	if f.down.Load() {
		return false, errDown
	}
	return f.Store.PutAcl(ctx, acl)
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
	users   *accounts
	acl     *group.AclSync
	groups  *group.Service
	rpc     *grpcapi.Server
	http    http.Handler
	log     *slog.Logger
	name    string // of every group; must never be in the logs
	about   string // the same for descriptions
	onEvent func()
}

func (s *servers) newEnv(t *testing.T) *env {
	t.Helper()
	database := fmt.Sprintf("group_%d", s.databases.Add(1))
	s.createDatabase(t, "CREATE DATABASE "+database+" TEMPLATE template_group")
	e := &env{servers: s, dsn: s.databaseDSN(database), clock: testkit.NewClock(time.Now()),
		users: &accounts{states: map[group.UserID]group.AccountState{}},
		name:  "name-" + uuid.NewString(), about: "about-" + uuid.NewString()}

	// Everything that is logged at any level must be free of names.
	logs := &syncBuffer{}
	e.log = logging.New(logs, logging.Options{Service: "group", Level: slog.LevelDebug})
	t.Cleanup(func() {
		if out := logs.String(); strings.Contains(out, e.name) || strings.Contains(out, e.about) {
			t.Errorf("a group's name or description was logged:\n%s", out)
		}
	})

	var err error
	if e.db, err = postgres.Open(e.dsn, s.telemetry, func() {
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

	m := metrics.New(noRegistry{})
	e.acl = group.NewAclSync(e.db, e.redis, m, e.log)
	e.groups = group.NewService(group.Deps{Store: e.db, Acl: e.acl, Users: e.users, MaxMembers: group.MaxMembers, Metrics: m, Now: e.clock.Now})
	e.rpc = grpcapi.NewServer(e.acl, e.db, e.db, e.log)
	e.http = s.telemetry.WrapHTTP(httpapi.New(e.groups, httpapi.Options{JoinTimes: true}, e.log))
	return e
}

// reply is an answer of the HTTP API.
type reply struct {
	Status int
	Body   map[string]any
}

// code is the error code, or "".
func (r reply) code() string {
	e, _ := r.Body["error"].(map[string]any)
	code, _ := e["code"].(string)
	return code
}

func (r reply) text(name string) string {
	s, _ := r.Body[name].(string)
	return s
}

func (r reply) number(name string) int {
	n, _ := r.Body[name].(float64)
	return int(n)
}

func (r reply) String() string { return fmt.Sprintf("status %d, error %q", r.Status, r.code()) }

func (r reply) want(t *testing.T, status int, code string) reply {
	t.Helper()
	if r.Status != status || r.code() != code {
		t.Fatalf("got %v, want status %d, error %q", r, status, code)
	}
	return r
}

type dict = map[string]any

func newUser() string { return uuid.Must(uuid.NewV7()).String() }

func newUsers(n int) []string {
	list := make([]string, n)
	for i := range list {
		list[i] = newUser()
	}
	return list
}

// sendWith makes one request. body is encoded as JSON unless it is nil; a
// string is sent as it is.
func (e *env) sendWith(header http.Header, method, path string, body any) reply {
	var content bytes.Buffer
	if text, ok := body.(string); ok {
		content.WriteString(text)
	} else if body != nil {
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
	answer := reply{Status: w.Code}
	if w.Body.Len() > 0 {
		if err := json.Unmarshal(w.Body.Bytes(), &answer.Body); err != nil {
			panic(fmt.Sprintf("%s %s: body is not JSON", method, path))
		}
	}
	return answer
}

// headers are what the gateway takes from an access token.
func headers(user string) http.Header {
	return http.Header{"X-User-Id": {user}, "X-Device-Id": {uuid.NewString()}, "X-Device-Kind": {"phone"}}
}

func (e *env) send(user, method, path string, body any) reply {
	return e.sendWith(headers(user), method, path, body)
}

func (e *env) create(creator, key string, members ...string) reply {
	h := headers(creator)
	h.Set("Idempotency-Key", key)
	return e.sendWith(h, "POST", "/v1/groups", dict{"name": e.name, "description": e.about, "member_ids": members})
}

// newGroup returns the path of a new group.
func (e *env) newGroup(t *testing.T, creator string, members ...string) (id, path string) {
	t.Helper()
	id = e.create(creator, uuid.NewString(), members...).want(t, 201, "").text("group_id")
	return id, "/v1/groups/" + id
}

// roles returns the members as "<user>:<role>", in the order of the answer.
func (e *env) roles(t *testing.T, user, path string) string {
	t.Helper()
	var out []string
	for _, m := range e.send(user, "GET", path+"/members", nil).want(t, 200, "").Body["members"].([]any) {
		out = append(out, m.(dict)["user_id"].(string)+":"+m.(dict)["role"].(string))
	}
	return strings.Join(out, " ")
}

func (e *env) aclField(t *testing.T, id, field string) string {
	t.Helper()
	return e.raw.HGet(t.Context(), "acl:group:"+id, field).Val()
}

// wantCopy checks that Redis has exactly what PostgreSQL has.
func (e *env) wantCopy(t *testing.T, id string) {
	t.Helper()
	s, err := e.db.Snapshot(t.Context(), mustID[group.ID](t, id))
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]string{"_v": fmt.Sprint(s.Version), "_send": string(s.SendPolicy)}
	for _, m := range s.Members {
		want[m.User.String()] = string(m.Role)[:1]
	}
	have := e.raw.HGetAll(t.Context(), "acl:group:"+id).Val()
	same(t, "fields in Redis", len(have), len(want))
	for field, value := range want {
		same(t, field+" in Redis", have[field], value)
	}
	same(t, "synced", query[bool](t, e, `SELECT acl_synced_version = version FROM groups WHERE id = $1`, id), true)
}

// events reads and empties the outbox.
func (e *env) events(t *testing.T) []*group.Event {
	t.Helper()
	rows, err := e.sql.Query(t.Context(), `WITH gone AS (DELETE FROM outbox RETURNING id, payload) SELECT payload FROM gone ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	payloads, err := pgx.CollectRows(rows, pgx.RowTo[[]byte])
	if err != nil {
		t.Fatal(err)
	}
	list := make([]*group.Event, len(payloads))
	for i, payload := range payloads {
		list[i] = &group.Event{}
		if err := proto.Unmarshal(payload, list[i]); err != nil {
			t.Fatal(err)
		}
	}
	return list
}

// describe shortens events to "<version> <kind>".
func describe(list []*group.Event) string {
	out := make([]string, len(list))
	for i, event := range list {
		field := event.ProtoReflect().WhichOneof(event.ProtoReflect().Descriptor().Oneofs().ByName("change"))
		out[i] = fmt.Sprintf("%d %s", event.Meta.Version, field.Name())
	}
	return strings.Join(out, ", ")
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

func mustID[T group.AnyID](t *testing.T, text string) T {
	t.Helper()
	id, err := group.ParseID[T](text)
	if err != nil {
		t.Fatal(err)
	}
	return id
}
