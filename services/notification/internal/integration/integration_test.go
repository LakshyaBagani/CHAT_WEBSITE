//go:build integration

// Package integration tests the service with a real PostgreSQL, Redis and Kafka,
// and with stand-ins for the providers and the other services.
package integration

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	notificationv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/notification/v1"
	userv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/user/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/notification/internal/events"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/notification/internal/httpapi"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/notification/internal/metrics"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/notification/internal/notification"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/notification/internal/postgres"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/notification/internal/provider"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/notification/internal/redisstore"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/notification/internal/storetest"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/telemetry"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/testkit"
)

type servers struct {
	postgres, redis, kafka string
	tel                    *telemetry.Telemetry
}

func TestIntegration(t *testing.T) {
	s := &servers{}
	var wg sync.WaitGroup // testkit's Fatal ends only its goroutine; the check below notices
	wg.Go(func() { s.postgres = testkit.Postgres(t) })
	wg.Go(func() { s.redis = testkit.Redis(t) })
	wg.Go(func() { s.kafka = testkit.Kafka(t) })
	wg.Wait()
	if t.Failed() {
		t.FailNow()
	}
	for range 2 { // the second run finds nothing to do
		if err := postgres.Migrate(t.Context(), s.postgres); err != nil {
			t.Fatal(err)
		}
	}
	var err error
	if s.tel, err = telemetry.New(t.Context(), telemetry.Options{Service: "notification"}, slog.New(slog.DiscardHandler)); err != nil {
		t.Fatal(err)
	}
	s.createTopics(t)
	t.Run("store", func(t *testing.T) { storetest.Run(t, s.openDB(t)) }) // alone: it looks at all unsynced mutes
	t.Run("parallel", func(t *testing.T) {
		for name, test := range map[string]func(*testing.T, *servers){
			"one token on two devices at once": oneTokenTwice,
			"a token and the removal at once":  tokenAndRemovalAtOnce,
			"one server sends mutes":           oneServerSendsMutes,
			"events in Redis":                  eventsInRedis,
			"from Kafka to the phone":          fromKafkaToThePhone,
		} {
			t.Run(name, func(t *testing.T) { t.Parallel(); test(t, s) })
		}
	})
}

func (s *servers) openDB(t *testing.T) *postgres.DB {
	t.Helper()
	db, err := postgres.Open(s.postgres, s.tel)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(db.Close)
	return db
}

func (s *servers) createTopics(t *testing.T) {
	client, err := kgo.NewClient(kgo.SeedBrokers(s.kafka))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	req := kmsg.NewPtrCreateTopicsRequest()
	req.TimeoutMillis = 10_000
	for _, name := range []string{"notify.push", "notify.calls", "user.events", "failed.notification"} {
		topic := kmsg.NewCreateTopicsRequestTopic()
		topic.Topic, topic.NumPartitions, topic.ReplicationFactor = name, 6, 1
		req.Topics = append(req.Topics, topic)
	}
	resp, err := req.RequestWith(t.Context(), client)
	if err != nil {
		t.Fatal(err)
	}
	for _, topic := range resp.Topics {
		if topic.ErrorCode != 0 {
			t.Fatalf("topic %s: error %d", topic.Topic, topic.ErrorCode)
		}
	}
}

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func oneTokenTwice(t *testing.T, s *servers) {
	db := s.openDB(t)
	token := logging.NewSecret(uuid.NewString())
	users := make([]notification.UserID, 10)
	var wg sync.WaitGroup
	for i := range users {
		users[i] = storetest.NewID[notification.UserID]()
		wg.Go(func() {
			p := storetest.NewPhone(notification.Android)
			p.Token = token
			// It may be told to try again, but never leaves two rows.
			if err := db.SetPhone(t.Context(), users[i], p, time.Now()); err != nil && strings.Contains(err.Error(), token.Reveal()) {
				t.Errorf("the error shows the token: %v", err)
			}
		})
	}
	wg.Wait()
	n := 0
	for _, u := range users {
		list, err := db.Recipients(t.Context(), u, notification.Chat{}, time.Now())
		check(t, err)
		n += len(list)
	}
	if n != 1 {
		t.Errorf("the token is on %d devices", n)
	}
}

func tokenAndRemovalAtOnce(t *testing.T, s *servers) {
	db := s.openDB(t)
	accepted, refused := 0, 0
	for i := range 200 {
		u, p := storetest.NewID[notification.UserID](), storetest.NewPhone(notification.Android)
		var wg sync.WaitGroup
		var saved, removed error
		start := make(chan struct{})
		wg.Go(func() { <-start; saved = db.SetPhone(t.Context(), u, p, time.Now()) })
		wg.Go(func() {
			<-start
			if i%2 == 0 {
				removed = db.RemoveDevice(t.Context(), u, p.Device, time.Now())
			} else {
				removed = db.DeleteUser(t.Context(), u, time.Now())
			}
		})
		close(start)
		wg.Wait()
		check(t, removed)
		switch {
		case saved == nil:
			accepted++
		case errors.Is(saved, notification.ErrLoggedOut):
			refused++
		default:
			t.Fatal(saved)
		}
		list, err := db.Recipients(t.Context(), u, notification.Chat{}, time.Now())
		check(t, err)
		if len(list) != 0 {
			t.Fatalf("round %d: a removed phone still gets pushes", i)
		}
	}
	t.Logf("request first %d times, removal first %d times", accepted, refused)

	// The dangerous overlap, on purpose: the request has looked for a removal and
	// found none, but has not saved yet. The removal must wait for it.
	u, p := storetest.NewID[notification.UserID](), storetest.NewPhone(notification.Android)
	conn, err := pgx.Connect(t.Context(), s.postgres)
	check(t, err)
	defer func() { _ = conn.Close(context.Background()) }()
	tx, err := conn.Begin(t.Context())
	check(t, err)
	_, err = tx.Exec(t.Context(), `SELECT pg_advisory_xact_lock(7002, hashtext($1))`, u.String())
	check(t, err)
	removed := make(chan error, 1)
	go func() { removed <- db.RemoveDevice(t.Context(), u, p.Device, time.Now()) }()
	testkit.Eventually(t, 2*time.Second, "the removal to wait", func() bool {
		var waiting bool
		err := tx.QueryRow(t.Context(), `SELECT EXISTS (SELECT FROM pg_locks WHERE locktype = 'advisory' AND NOT granted
			AND classid = 7002 AND objid = hashtext($1)::bit(32)::bigint::oid)`, u.String()).Scan(&waiting)
		return err == nil && waiting
	})
	_, err = tx.Exec(t.Context(), `INSERT INTO push_tokens (device_id, user_id, platform, token, updated_at) VALUES ($1, $2, 'android', $3, now())`,
		p.Device.UUID, u.UUID, p.Token.Reveal())
	check(t, err)
	check(t, tx.Commit(t.Context()))
	check(t, <-removed)
	if list, err := db.Recipients(t.Context(), u, notification.Chat{}, time.Now()); err != nil || len(list) != 0 {
		t.Errorf("%d phones, %v", len(list), err)
	}
}

func oneServerSendsMutes(t *testing.T, s *servers) {
	a, b := s.openDB(t), s.openDB(t)
	ran := false
	check(t, a.Alone(t.Context(), func(ctx context.Context) error {
		return b.Alone(ctx, func(context.Context) error { ran = true; return nil })
	}))
	if ran {
		t.Error("two servers at once")
	}
	check(t, b.Alone(t.Context(), func(context.Context) error { ran = true; return nil }))
	if !ran {
		t.Error("the lock was not given back")
	}
}

func eventsInRedis(t *testing.T, s *servers) {
	store := redisstore.Open(redisstore.Options{Addr: s.redis}, s.tel)
	defer func() { _ = store.Close() }()
	raw := redis.NewClient(&redis.Options{Addr: s.redis})
	defer func() { _ = raw.Close() }()
	ctx, e := t.Context(), storetest.NewID[notification.EventID]()
	key := "notif:seen:" + e.String()
	me, other := notification.ClaimID{UUID: uuid.New()}, notification.ClaimID{UUID: uuid.New()}
	claim := func(by notification.ClaimID, life time.Duration, want notification.SeenState) {
		t.Helper()
		if got, err := store.Claim(ctx, e, by, life); err != nil || got != want {
			t.Fatalf("got %v, %v, want %v", got, err, want)
		}
	}
	row := func(value string, life time.Duration) {
		t.Helper()
		got, ttl := raw.Get(ctx, key).Val(), raw.TTL(ctx, key).Val()
		if got != value || ttl > life || ttl < life-10*time.Second {
			t.Fatalf("%q for %v", got, ttl)
		}
	}
	claim(me, 12*time.Second, notification.Claimed)
	row("claimed:"+me.String(), 12*time.Second)
	claim(other, time.Minute, notification.Taken)
	row("claimed:"+me.String(), 12*time.Second)
	claim(me, time.Minute, notification.Claimed) // renewed
	row("claimed:"+me.String(), time.Minute)
	check(t, store.Release(ctx, e, other)) // not theirs
	claim(other, time.Minute, notification.Taken)
	check(t, store.Release(ctx, e, me))
	claim(other, time.Minute, notification.Claimed)
	check(t, store.MarkSent(ctx, e))
	row("sent", 24*time.Hour)
	claim(other, time.Minute, notification.Sent)
	check(t, store.Release(ctx, e, other))
	row("sent", 24*time.Hour)

	e = storetest.NewID[notification.EventID]()
	var wg sync.WaitGroup
	states := make([]notification.SeenState, 20)
	for i := range states {
		wg.Go(func() { states[i], _ = store.Claim(ctx, e, notification.ClaimID{UUID: uuid.New()}, time.Minute) })
	}
	wg.Wait()
	slices.Sort(states)
	if states[0] != notification.Claimed || states[1] != notification.Taken {
		t.Errorf("states %v", states)
	}
}

// phones plays both providers and collects what they get.
type phones struct {
	mu     sync.Mutex
	pushes []notification.Push
	answer func(notification.Push) error
}

func (p *phones) Send(_ context.Context, push notification.Push) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.answer != nil {
		if err := p.answer(push); err != nil {
			return err
		}
	}
	p.pushes = append(p.pushes, push)
	return nil
}

// got lists the types of the pushes to one phone.
func (p *phones) got(token logging.Token) string {
	p.mu.Lock()
	defer p.mu.Unlock()
	var list []string
	for _, push := range p.pushes {
		if push.Token == token {
			list = append(list, push.Data["type"])
		}
	}
	return strings.Join(list, " ")
}

type noNames struct{}

func (noNames) Names(context.Context, notification.UserID, notification.Chat) (n notification.Names) {
	return n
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

func fromKafkaToThePhone(t *testing.T, s *servers) {
	db := s.openDB(t)
	seen := redisstore.Open(redisstore.Options{Addr: s.redis}, s.tel)
	t.Cleanup(func() { _ = seen.Close() })
	provided, logs := &phones{}, &syncBuffer{}
	log := logging.New(logs, logging.Options{Service: "notification", Level: slog.LevelDebug})
	settings := notification.NewSettings(db, func() {}, time.Now)
	deps := notification.Deps{Phones: db, Seen: seen, Names: noNames{}, Metrics: metrics.New(prometheus.NewRegistry()), Log: log, Now: time.Now,
		Senders: map[notification.Platform]notification.Sender{
			notification.Android: provider.Guard("fcm", provided, s.tel), notification.IOS: provider.Guard("apns", provided, s.tel)}}
	start := func() (stop func()) {
		ctx, cancel := context.WithCancel(context.Background())
		var wg sync.WaitGroup
		messages, err := events.NewConsumer([]string{s.kafka}, "test", events.Messages(notification.NewPusher(deps)), s.tel, log)
		check(t, err)
		calls, err := events.NewConsumer([]string{s.kafka}, "test", events.Calls(notification.NewPusher(deps)), s.tel, log)
		check(t, err)
		users, err := events.NewConsumer([]string{s.kafka}, "test", events.Users(settings), s.tel, log)
		check(t, err)
		wg.Go(func() { messages.Run(ctx) })
		wg.Go(func() { calls.Run(ctx) })
		wg.Go(func() { users.Run(ctx) })
		return sync.OnceFunc(func() { cancel(); wg.Wait() })
	}
	stop := start()
	t.Cleanup(func() { stop() })

	client, err := kgo.NewClient(kgo.SeedBrokers(s.kafka), kgo.ConsumeTopics("failed.notification"), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	check(t, err)
	t.Cleanup(client.Close)
	send := func(topic, key string, values ...proto.Message) {
		t.Helper()
		for _, value := range values {
			encoded, err := proto.Marshal(value)
			check(t, err)
			check(t, client.ProduceSync(t.Context(), &kgo.Record{Topic: topic, Key: []byte(key), Value: encoded}).FirstErr())
		}
	}
	const preview = "preview-c40e91"
	chatID := uuid.NewString()
	chat := &commonv1.ChatRef{Kind: commonv1.ChatKind_CHAT_KIND_DIRECT, Id: chatID}
	meta := func() *commonv1.EventMeta {
		return &commonv1.EventMeta{EventId: uuid.NewString(), OccurredAtMs: time.Now().UnixMilli()}
	}
	message := func(u notification.UserID) (m, retract *notificationv1.PushCommand) {
		id := uuid.NewString()
		return &notificationv1.PushCommand{Meta: meta(), UserId: u.String(), Command: &notificationv1.PushCommand_Message{
				Message: &notificationv1.MessagePush{Chat: chat, MessageId: id, SenderId: chatID, Preview: preview}}},
			&notificationv1.PushCommand{Meta: meta(), UserId: u.String(), Command: &notificationv1.PushCommand_Retract{
				Retract: &notificationv1.RetractPush{Chat: chat, MessageId: id}}}
	}
	ring := func(u notification.UserID) *notificationv1.PushCommand {
		return &notificationv1.PushCommand{Meta: meta(), UserId: u.String(), ExpiresAtMs: time.Now().Add(45 * time.Second).UnixMilli(),
			Command: &notificationv1.PushCommand_Ring{Ring: &notificationv1.RingPush{Chat: chat, CallId: uuid.NewString(), CallerId: chatID}}}
	}
	newUser := func(platform notification.Platform) (notification.UserID, notification.Phone) {
		u, p := storetest.NewID[notification.UserID](), storetest.NewPhone(platform)
		check(t, settings.SetPhone(t.Context(), u, p))
		return u, p
	}
	wait := func(p notification.Phone, want string) {
		t.Helper()
		testkit.Eventually(t, 30*time.Second, fmt.Sprintf("%q", want), func() bool { return provided.got(p.Token) == want })
	}

	// In order, and once each, although every record arrives twice.
	u, p := newUser(notification.Android)
	var all []proto.Message
	var want []string
	for range 20 {
		m, r := message(u)
		all = append(all, m, m, r, r)
		want = append(want, "message", "retract")
	}
	send("notify.push", u.String(), all...)
	wait(p, strings.Join(want, " "))

	// Muted, through the API. The ring still comes.
	api := httpapi.New(settings, log, time.Now)
	u, p = newUser(notification.Android)
	r := httptest.NewRequest(http.MethodPut, "/v1/mutes/direct/"+chatID, strings.NewReader(`{"for":"8h"}`))
	r.Header = http.Header{"X-User-Id": {u.String()}, "X-Device-Id": {uuid.NewString()}, "X-Device-Kind": {"web"}}
	w := httptest.NewRecorder()
	if api.ServeHTTP(w, r); w.Code != http.StatusOK {
		t.Fatalf("mute: %d", w.Code)
	}
	m, retract := message(u)
	send("notify.push", u.String(), m, retract) // the retract shows that the message was handled
	wait(p, "retract")
	send("notify.calls", u.String(), ring(u))
	wait(p, "retract ring")

	// Rubbish goes to the failed topic, and the next record is handled.
	u, p = newUser(notification.Android)
	check(t, client.ProduceSync(t.Context(), &kgo.Record{Topic: "notify.push", Key: []byte(u.String()), Value: []byte("\xff" + preview)}).FirstErr())
	m, _ = message(u)
	send("notify.push", u.String(), m)
	wait(p, "message")
	failed := client.PollRecords(t.Context(), 1).Records()
	var record commonv1.FailedRecord
	check(t, proto.Unmarshal(failed[0].Value, &record))
	if record.Topic != "notify.push" || string(record.Key) != u.String() || strings.Contains(record.Error, preview) {
		t.Errorf("failed record %v", &record)
	}

	// Logged out, and deleted.
	u, p = newUser(notification.IOS)
	send("user.events", u.String(), &userv1.UserEvent{Meta: meta(), UserId: u.String(), Change: &userv1.UserEvent_DeviceLoggedOut{
		DeviceLoggedOut: &userv1.DeviceLoggedOut{DeviceId: p.Device.String()}}})
	gone := func(u notification.UserID) {
		t.Helper()
		testkit.Eventually(t, 30*time.Second, "the token to go", func() bool {
			list, err := db.Recipients(t.Context(), u, notification.Chat{}, time.Now())
			return err == nil && len(list) == 0
		})
	}
	gone(u)
	u, _ = newUser(notification.IOS)
	check(t, db.SetMute(t.Context(), u, notification.Chat{Kind: notification.Group, ID: storetest.NewID[notification.ChatID]()}, notification.Forever))
	send("user.events", u.String(), &userv1.UserEvent{Meta: meta(), UserId: u.String(), Change: &userv1.UserEvent_UserDeleted{UserDeleted: &userv1.UserDeleted{}}})
	gone(u)
	if list, err := db.Mutes(t.Context(), u, time.Now()); err != nil || len(list) != 0 {
		t.Errorf("mutes of a deleted user: %v, %v", list, err)
	}

	// The provider hangs on to one phone's push while the server stops. The next
	// server sends it, and nothing that was sent before is sent again.
	u, p = newUser(notification.Android)
	other, q := newUser(notification.IOS)
	provided.mu.Lock()
	before := len(provided.pushes)
	provided.answer = func(push notification.Push) error {
		if push.Token == p.Token {
			return &notification.TryLater{Reason: "status 429", OnePhone: true, After: time.Hour}
		}
		return nil
	}
	provided.mu.Unlock()
	m, _ = message(u)
	n, _ := message(other)
	send("notify.push", u.String(), m)
	send("notify.push", other.String(), n)
	wait(q, "message")
	stop()
	provided.mu.Lock()
	provided.answer = nil
	provided.mu.Unlock()
	stop = start()
	wait(p, "message")
	provided.mu.Lock()
	if n := len(provided.pushes) - before; n != 2 {
		t.Errorf("%d pushes for 2 messages", n)
	}
	provided.mu.Unlock()
	stop()

	out := logs.String()
	conn, err := pgx.Connect(t.Context(), s.postgres)
	check(t, err)
	defer func() { _ = conn.Close(context.Background()) }()
	rows, err := conn.Query(t.Context(), `SELECT token FROM push_tokens`)
	check(t, err)
	secrets, err := pgx.CollectRows(rows, pgx.RowTo[string])
	check(t, err)
	if len(secrets) < 5 || out == "" {
		t.Error("nothing to look for")
	}
	for _, secret := range append(secrets, preview) {
		if strings.Contains(out, secret) {
			t.Errorf("a secret was logged:\n%s", out)
			break
		}
	}
}
