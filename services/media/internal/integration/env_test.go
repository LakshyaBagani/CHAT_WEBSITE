//go:build integration

// Package integration tests the whole service through its HTTP API, with a real
// PostgreSQL, Kafka and file storage, and with stand-ins for User and
// Connection.
package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	connectionv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/connection/v1"
	mediav1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/media/v1"
	userv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/user/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/media/internal/clients"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/media/internal/events"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/media/internal/file"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/media/internal/grpcapi"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/media/internal/httpapi"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/media/internal/media"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/media/internal/metrics"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/media/internal/postgres"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/media/internal/reupload"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/media/internal/storage"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/media/internal/transfer"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/telemetry"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/testkit"
)

const (
	urlTTL       = 15 * time.Minute
	fileTTL      = 30 * 24 * time.Hour
	unlinkedWait = time.Hour
	day          = 24 * time.Hour
)

// servers are shared by all tests. Each test has its own database, and new ids
// in the storage and in Kafka.
type servers struct {
	postgres  string // DSN of the server's first database
	kafka     string
	storage   *storage.Client
	raw       *minio.Core // for looking at objects
	telemetry *telemetry.Telemetry
	databases atomic.Int64
}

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
	var files testkit.Storage
	var wg sync.WaitGroup // testkit's Fatal ends only its goroutine; the check below notices
	wg.Go(func() { s.postgres = testkit.Postgres(t) })
	wg.Go(func() { s.kafka = testkit.Kafka(t) })
	wg.Go(func() { files = testkit.ObjectStorage(t) })
	wg.Wait()
	if t.Failed() {
		t.FailNow()
	}
	s.createDatabase(t, `CREATE DATABASE template_media`)
	for range 2 { // the second run finds nothing to do
		if err := postgres.Migrate(t.Context(), s.databaseDSN("template_media")); err != nil {
			t.Fatal(err)
		}
	}
	var err error
	if s.telemetry, err = telemetry.New(t.Context(), telemetry.Options{Service: "media"}, slog.New(slog.DiscardHandler)); err != nil {
		t.Fatal(err)
	}
	if s.raw, err = minio.NewCore(files.Endpoint, &minio.Options{Creds: credentials.NewStaticV4(files.AccessKey, files.SecretKey, "")}); err != nil {
		t.Fatal(err)
	}
	for _, bucket := range []string{"media", "transfer"} {
		if err := s.raw.MakeBucket(t.Context(), bucket, minio.MakeBucketOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	if s.storage, err = storage.Open(storage.Options{
		Endpoint: files.Endpoint, PublicEndpoint: &url.URL{Scheme: "http", Host: files.Endpoint}, Region: "us-east-1",
		AccessKey: files.AccessKey, SecretKey: logging.NewSecret(files.SecretKey),
	}, s.telemetry); err != nil {
		t.Fatal(err)
	}
	return s
}

var errDown = errors.New("is down")

// flakyObjects is a real bucket that can fail before or after a call has
// worked, as if this server or the network had stopped there.
type flakyObjects struct {
	*storage.Bucket
	mu     sync.Mutex
	before string // the name of the call that is not made
	after  string // the name of the call whose answer gets lost
}

func (f *flakyObjects) fail(before, after string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.before, f.after = before, after
}

func (f *flakyObjects) do(name string, call func() error) error {
	f.mu.Lock()
	before, after := f.before == name, f.after == name
	f.mu.Unlock()
	if before {
		return errDown
	}
	err := call()
	if after {
		return errDown
	}
	return err
}

func (f *flakyObjects) StartUpload(ctx context.Context, key string) (id string, err error) {
	err = f.do("start", func() (err error) { id, err = f.Bucket.StartUpload(ctx, key); return err })
	return id, err
}

func (f *flakyObjects) Complete(ctx context.Context, key, uploadID string, parts []storage.Part) error {
	return f.do("complete", func() error { return f.Bucket.Complete(ctx, key, uploadID, parts) })
}

func (f *flakyObjects) Size(ctx context.Context, key string) (size int64, err error) {
	err = f.do("size", func() (err error) { size, err = f.Bucket.Size(ctx, key); return err })
	return size, err
}

func (f *flakyObjects) Abort(ctx context.Context, key, uploadID string) error {
	return f.do("abort", func() error { return f.Bucket.Abort(ctx, key, uploadID) })
}

func (f *flakyObjects) Delete(ctx context.Context, key string) error {
	return f.do("delete", func() error { return f.Bucket.Delete(ctx, key) })
}

// fakeUsers is a stand-in for the User service.
type fakeUsers struct {
	userv1.UnimplementedUserServiceServer
	mu      sync.Mutex
	devices map[string][]*userv1.Device
}

func (f *fakeUsers) ListDevices(_ context.Context, r *userv1.ListDevicesRequest) (*userv1.ListDevicesResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return &userv1.ListDevicesResponse{Devices: slices.Clone(f.devices[r.UserId])}, nil
}

func (f *fakeUsers) add(user, device string, kind commonv1.DeviceKind, state userv1.DeviceState) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.devices[user] = append(f.devices[user], &userv1.Device{DeviceId: device, Kind: kind, State: state,
		LinkedAtMs: int64(len(f.devices[user]) + 1)})
}

// fakeConnection is a stand-in for the Connection service.
type fakeConnection struct {
	connectionv1.UnimplementedConnectionServiceServer
	mu      sync.Mutex
	offline map[string]bool
	sent    map[string][]string // by device
}

func (f *fakeConnection) Send(_ context.Context, r *connectionv1.SendRequest) (*connectionv1.SendResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	resp := &connectionv1.SendResponse{}
	for _, target := range r.Targets {
		if f.offline[target.DeviceId] {
			continue
		}
		f.sent[target.DeviceId] = append(f.sent[target.DeviceId], describe(r.Event))
		resp.Reached = append(resp.Reached, target)
	}
	return resp, nil
}

func describe(e *connectionv1.ServerEvent) string {
	switch e := e.Event.(type) {
	case *connectionv1.ServerEvent_Transfer:
		text := strings.ToLower(strings.TrimPrefix(e.Transfer.State.String(), "TRANSFER_STATE_"))
		if e.Transfer.Part > 0 {
			text += fmt.Sprintf(" %d", e.Transfer.Part)
		}
		return text
	case *connectionv1.ServerEvent_MediaRequested:
		return "requested " + e.MediaRequested.RequestId + " " + e.MediaRequested.FileId + " " + e.MediaRequested.MessageId
	case *connectionv1.ServerEvent_MediaReady:
		return "ready " + e.MediaReady.RequestId + " " + e.MediaReady.FileId
	}
	return "?"
}

func (f *fakeConnection) setOffline(device string, offline bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.offline[device] = offline
}

// take returns and forgets what a device got.
func (f *fakeConnection) take(device string) []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	list := f.sent[device]
	delete(f.sent, device)
	return list
}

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
	db        *postgres.DB
	sql       *pgx.Conn // for looking at rows; only for the test's own goroutine
	clock     *testkit.Clock
	users     *fakeUsers
	conn      *fakeConnection
	objects   *flakyObjects
	parts     *flakyObjects
	files     *file.Service
	transfers *transfer.Service
	requests  *reupload.Service
	links     events.Handler
	accounts  events.Handler
	rpc       *grpcapi.Server
	http      http.Handler
	log       *slog.Logger
	onEvent   atomic.Pointer[func()]

	mu      sync.Mutex
	secrets []string // must never be in the logs
}

func (s *servers) newEnv(t *testing.T) *env {
	t.Helper()
	name := fmt.Sprintf("media_%d", s.databases.Add(1))
	s.createDatabase(t, "CREATE DATABASE "+name+" TEMPLATE template_media")
	e := &env{servers: s, clock: testkit.NewClock(time.Now().Truncate(time.Millisecond)),
		users:   &fakeUsers{devices: map[string][]*userv1.Device{}},
		conn:    &fakeConnection{offline: map[string]bool{}, sent: map[string][]string{}},
		objects: &flakyObjects{Bucket: s.storage.Bucket("media")}, parts: &flakyObjects{Bucket: s.storage.Bucket("transfer")}}

	// Everything that is logged at any level must be free of secrets.
	logs := &syncBuffer{}
	e.log = logging.New(logs, logging.Options{Service: "media", Level: slog.LevelDebug})
	t.Cleanup(func() {
		out := logs.String()
		e.mu.Lock()
		defer e.mu.Unlock()
		for _, secret := range e.secrets {
			if strings.Contains(out, secret) {
				t.Errorf("a signed address, code or file id was logged:\n%s", out)
				return
			}
		}
	})

	var err error
	if e.db, err = postgres.Open(s.databaseDSN(name), s.telemetry, func() {
		if f := e.onEvent.Load(); f != nil {
			(*f)()
		}
	}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(e.db.Close)
	if e.sql, err = pgx.Connect(t.Context(), s.databaseDSN(name)); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = e.sql.Close(context.Background()) })

	server := grpc.NewServer()
	userv1.RegisterUserServiceServer(server, e.users)
	connectionv1.RegisterConnectionServiceServer(server, e.conn)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	served := make(chan struct{})
	go func() { defer close(served); _ = server.Serve(listener) }()
	t.Cleanup(func() { server.Stop(); <-served })
	conn, err := clients.Dial("neighbour", listener.Addr().String(), s.telemetry)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	users, connections := clients.NewUsers(conn, s.telemetry), clients.NewConnections(conn, s.telemetry)

	m := metrics.New(noRegistry{})
	e.files = file.NewService(file.Deps{DB: e.db, Objects: e.objects, URLTTL: urlTTL, FileTTL: fileTTL,
		UnlinkedWait: unlinkedWait, Metrics: m, Log: e.log, Now: e.clock.Now})
	e.requests = reupload.NewService(reupload.Deps{DB: e.db, Devices: users, Notifier: connections, Log: e.log, Now: e.clock.Now})
	e.transfers = transfer.NewService(transfer.Deps{DB: e.db, Objects: e.parts, Devices: users, Notifier: connections,
		URLTTL: urlTTL, Metrics: m, Log: e.log, Now: e.clock.Now})
	e.links, e.accounts = events.HandleLinks(e.files), events.HandleUsers(e.files, e.transfers)
	e.rpc = grpcapi.NewServer(e.files, e.log)
	e.http = s.telemetry.WrapHTTP(httpapi.New(httpapi.Deps{Files: e.files, Requests: e.requests, Transfers: e.transfers, Log: e.log}))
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

// secretURL remembers the signature of an address, which must not be logged.
func (e *env) secretURL(address string) string {
	if u, err := url.Parse(address); err == nil {
		e.secret(u.Query().Get("X-Amz-Signature"))
	}
	return address
}

// reply is an answer of the HTTP API.
type reply struct {
	Status int
	Body   map[string]any
}

func (r reply) code() string {
	e, _ := r.Body["error"].(map[string]any)
	code, _ := e["code"].(string)
	return code
}

func (r reply) text(name string) string {
	s, _ := r.Body[name].(string)
	return s
}

func (r reply) number(name string) int64 {
	n, _ := r.Body[name].(float64)
	return int64(n)
}

func numbers(list any) []int {
	values, _ := list.([]any)
	out := make([]int, len(values))
	for i, v := range values {
		out[i] = int(v.(float64))
	}
	return out
}

func (r reply) missing() []int {
	e, _ := r.Body["error"].(map[string]any)
	return numbers(e["missing"])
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
	answer := reply{Status: w.Code}
	if w.Body.Len() > 0 {
		if err := json.Unmarshal(w.Body.Bytes(), &answer.Body); err != nil {
			panic(fmt.Sprintf("%s %s: body is not JSON", method, path))
		}
	}
	return answer
}

// client is one device.
type client struct {
	e            *env
	user, device string
	kind         string
}

func newUUID() string { return uuid.Must(uuid.NewV7()).String() }

func (e *env) newUser() *client {
	c := &client{e: e, user: newUUID(), device: newUUID(), kind: "phone"}
	e.users.add(c.user, c.device, commonv1.DeviceKind_DEVICE_KIND_PHONE, userv1.DeviceState_DEVICE_STATE_ACTIVE)
	return c
}

// link adds another device of the same user.
func (c *client) link(kind string) *client {
	d := &client{e: c.e, user: c.user, device: newUUID(), kind: kind}
	protoKind := commonv1.DeviceKind_DEVICE_KIND_WEB
	if kind == "phone" {
		protoKind = commonv1.DeviceKind_DEVICE_KIND_PHONE
	}
	c.e.users.add(c.user, d.device, protoKind, userv1.DeviceState_DEVICE_STATE_ACTIVE)
	return d
}

func (c *client) sendWithKey(key, method, path string, body any) reply {
	h := http.Header{"X-User-Id": {c.user}, "X-Device-Id": {c.device}, "X-Device-Kind": {c.kind}}
	if key != "" {
		h["Idempotency-Key"] = []string{key}
	}
	return c.e.send(method, path, h, body)
}

func (c *client) send(method, path string, body any) reply {
	return c.sendWithKey("", method, path, body)
}

// content makes bytes that differ for each call.
func content(size int) []byte {
	b := make([]byte, size)
	source := rand.NewChaCha8([32]byte(append(uuid.New().NodeID(), make([]byte, 26)...)))
	_, _ = source.Read(b)
	return b
}

// put uploads to a signed address and returns the status.
func put(t *testing.T, address string, body io.Reader, size int64) int {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPut, address, body)
	if err != nil {
		t.Fatal(err)
	}
	req.ContentLength = size
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	return resp.StatusCode
}

func get(t *testing.T, address, byteRange string) (int, []byte, http.Header) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, address, nil)
	if err != nil {
		t.Fatal(err)
	}
	if byteRange != "" {
		req.Header.Set("Range", byteRange)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, b, resp.Header
}

// start begins an upload and returns the file id.
func (c *client) start(t *testing.T, kind string, size int) string {
	t.Helper()
	r := c.sendWithKey(uuid.NewString(), "POST", "/v1/media", dict{"kind": kind, "size_bytes": size}).want(t, 201, "")
	id := r.text("file_id")
	c.e.secret(id)
	return id
}

// partURLs asks for signed addresses.
func (c *client) partURLs(t *testing.T, id string, parts ...int) map[int]string {
	t.Helper()
	r := c.send("POST", "/v1/media/"+id+"/parts", dict{"parts": parts}).want(t, 200, "")
	urls := map[int]string{}
	for _, item := range r.Body["urls"].([]any) {
		u := item.(map[string]any)
		urls[int(u["part"].(float64))] = c.e.secretURL(u["url"].(string))
	}
	return urls
}

const partSize = 8 << 20

// upload sends parts of data.
func (c *client) upload(t *testing.T, id string, data []byte, parts ...int) {
	t.Helper()
	for n, address := range c.partURLs(t, id, parts...) {
		piece := data[(n-1)*partSize : min(n*partSize, len(data))]
		if status := put(t, address, bytes.NewReader(piece), int64(len(piece))); status != 200 {
			t.Fatalf("part %d: status %d", n, status)
		}
	}
}

// newFile uploads a small file.
func (c *client) newFile(t *testing.T, kind string) string {
	t.Helper()
	id := c.start(t, kind, 100)
	c.upload(t, id, content(100), 1)
	c.send("POST", "/v1/media/"+id+"/complete", nil).want(t, 200, "")
	return id
}

func (c *client) canDownload(id string) bool {
	r := c.send("GET", "/v1/media/"+id+"/download", nil)
	c.e.secretURL(r.text("url"))
	return r.Status == 200
}

func (e *env) objectExists(t *testing.T, bucket, key string) bool {
	t.Helper()
	_, err := e.raw.StatObject(t.Context(), bucket, key, minio.StatObjectOptions{})
	if err != nil && minio.ToErrorResponse(err).Code != "NoSuchKey" {
		t.Fatal(err)
	}
	return err == nil
}

// uploads counts the unfinished uploads of an object.
func (e *env) uploads(t *testing.T, key string) int {
	t.Helper()
	list, err := e.raw.ListMultipartUploads(t.Context(), "media", key, "", "", "", 1000)
	if err != nil {
		t.Fatal(err)
	}
	return len(list.Uploads)
}

// closedEvents reads and empties the outbox.
func (e *env) closedEvents(t *testing.T) []string {
	t.Helper()
	rows, err := e.sql.Query(t.Context(), `WITH gone AS (DELETE FROM outbox RETURNING id, payload) SELECT payload FROM gone ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	payloads, err := pgx.CollectRows(rows, pgx.RowTo[[]byte])
	if err != nil {
		t.Fatal(err)
	}
	var list []string
	for _, payload := range payloads {
		var event mediav1.MediaEvent
		if err := proto.Unmarshal(payload, &event); err != nil {
			t.Fatal(err)
		}
		list = append(list, describeClosed(&event))
	}
	return list
}

func describeClosed(e *mediav1.MediaEvent) string {
	c := e.GetTransferClosed()
	return strings.Join([]string{e.UserId, c.TransferId, c.FromDeviceId, c.ToDeviceId,
		strings.ToLower(strings.TrimPrefix(c.ToKind.String(), "DEVICE_KIND_")),
		strings.ToLower(strings.TrimPrefix(c.Outcome.String(), "TRANSFER_OUTCOME_"))}, " ")
}

func (e *env) userEvent(t *testing.T, event *userv1.UserEvent) {
	t.Helper()
	if err := e.accounts(t.Context(), encode(t, event)); err != nil {
		t.Fatal(err)
	}
}

func encode(t *testing.T, m proto.Message) []byte {
	t.Helper()
	b, err := proto.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	return b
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

func sameList[T comparable](t *testing.T, what string, got []T, want ...T) {
	t.Helper()
	if !slices.Equal(got, want) {
		t.Fatalf("%s = %v, want %v", what, got, want)
	}
}

func mustID[T media.AnyID](t *testing.T, text string) T {
	t.Helper()
	id, err := media.ParseID[T](text)
	if err != nil {
		t.Fatal(err)
	}
	return id
}
