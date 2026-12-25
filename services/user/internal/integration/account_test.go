//go:build integration

package integration

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	mediav1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/media/v1"
	userv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/user/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/events"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/postgres"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/redisstore"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/user"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/testkit"
)

func (e *env) aclField(t *testing.T, u, field string) string {
	t.Helper()
	return e.raw.HGet(t.Context(), "acl:user:"+u, field).Val()
}

func testBlocks(t *testing.T, e *env) {
	a, b := e.newUser(t), e.newUser(t)
	e.events(t)
	path := "/v1/blocks/" + b.user

	// Redis fails after the commit: not confirmed.
	e.redis.down.Store(true)
	a.send("PUT", path, nil).want(t, 503, "unavailable")
	same(t, "saved", query[int](t, e, `SELECT count(*) FROM blocks`), 1)
	same(t, "in Redis", e.aclField(t, a.user, b.user), "")
	a.send("PUT", path, nil).want(t, 503, "unavailable") // the repeat is not confirmed either
	if e.acl.Repair(t.Context()) == nil {
		t.Error("the job says that it wrote to a Redis that is down")
	}
	same(t, "synced", query[bool](t, e, `SELECT acl_synced_version < acl_version FROM users WHERE id = $1`, a.user), true)
	e.redis.down.Store(false)
	if err := e.acl.Repair(t.Context()); err != nil {
		t.Fatal(err)
	}
	same(t, "in Redis after the job", e.aclField(t, a.user, b.user), "1")
	same(t, "synced", query[bool](t, e, `SELECT acl_synced_version = acl_version FROM users WHERE id = $1`, a.user), true)

	a.send("PUT", path, nil).want(t, 204, "")
	same(t, "events for one block", strings.Join(describe(e.events(t)), ", "), "blocks")
	blocked := a.send("GET", "/v1/blocks", nil).want(t, 200, "").Body["blocked"].([]any)
	same(t, "blocked", len(blocked), 1)

	// A reload that read the list before the block comes late.
	id := mustID[user.ID](t, a.user)
	old, err := e.db.Acl(t.Context(), id)
	if err != nil {
		t.Fatal(err)
	}
	c := e.newUser(t)
	a.send("PUT", "/v1/blocks/"+c.user, nil).want(t, 204, "")
	if err := e.redis.PutAcl(t.Context(), old); err != nil {
		t.Fatal(err)
	}
	same(t, "newer block after an old reload", e.aclField(t, a.user, c.user), "1")
	if err := e.db.AclSynced(t.Context(), id, old.Version); err != nil {
		t.Fatal(err)
	}
	same(t, "synced version went back", query[bool](t, e, `SELECT acl_synced_version = acl_version FROM users WHERE id = $1`, a.user), true)

	a.send("DELETE", path, nil).want(t, 204, "")
	a.send("DELETE", path, nil).want(t, 204, "")
	same(t, "in Redis after unblocking", e.aclField(t, a.user, b.user), "")

	// Many changes at once: Redis ends with the list of PostgreSQL.
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Go(func() {
			if i%2 == 0 {
				a.send("PUT", path, nil)
			} else {
				a.send("DELETE", path, nil)
			}
		})
	}
	wg.Wait()
	want, err := e.db.Acl(t.Context(), id)
	if err != nil {
		t.Fatal(err)
	}
	same(t, "version in Redis", e.aclField(t, a.user, "_v"), strconv.FormatInt(want.Version, 10))
	same(t, "number of fields in Redis", e.raw.HLen(t.Context(), "acl:user:"+a.user).Val(), int64(2+len(want.Blocked)))
}

// testLateReload has a reload that read the list before a block. The block is
// confirmed, Redis loses its data, and only then the old list is written.
func testLateReload(t *testing.T, e *env) {
	for _, answerLost := range []bool{false, true} {
		a, b := e.newUser(t), e.newUser(t)
		ctx, leave := context.WithCancel(t.Context())
		defer leave()
		before := func() {
			a.send("PUT", "/v1/blocks/"+b.user, nil).want(t, 204, "")
			e.raw.Del(t.Context(), "acl:user:"+a.user)
			leave() // the caller of the reload is gone
		}
		e.redis.lost.Store(answerLost)
		e.redis.before.Store(&before)
		_, err := e.acl.Load(ctx, mustID[user.ID](t, a.user))
		same(t, "failed", err != nil, answerLost)
		if answerLost {
			if err := e.acl.Repair(t.Context()); err != nil {
				t.Fatal(err)
			}
		}
		same(t, "confirmed block in Redis", e.aclField(t, a.user, b.user), "1")
	}
}

func testStandby(t *testing.T, e *env) {
	// This Redis has no standby, so nothing can be confirmed, also not a repeat
	// that finds the list in place.
	store := redisstore.Open(redisstore.Options{Addr: e.servers.redis, WaitReplicas: 1}, e.telemetry)
	t.Cleanup(func() { _ = store.Close() })
	acl := user.Acl{User: user.ID{UUID: uuid.New()}, Version: 1, State: user.Active}
	for range 2 {
		if store.PutAcl(t.Context(), acl) == nil {
			t.Error("confirmed without a standby")
		}
	}
	same(t, "written", e.aclField(t, acl.User.String(), "_v"), "1")

	// With one, a list is confirmed when the standby has it too.
	addr, standbyAddr := testkit.RedisWithStandby(t)
	store = redisstore.Open(redisstore.Options{Addr: addr, WaitReplicas: 1}, e.telemetry)
	t.Cleanup(func() { _ = store.Close() })
	standby := redis.NewClient(&redis.Options{Addr: standbyAddr})
	t.Cleanup(func() { _ = standby.Close() })
	confirmed := func() bool { return store.PutAcl(t.Context(), acl) == nil }
	version := func() string { return standby.HGet(t.Context(), "acl:user:"+acl.User.String(), "_v").Val() }
	testkit.Eventually(t, 20*time.Second, "the standby to confirm", confirmed)
	same(t, "version of the standby", version(), "1")

	// The standby gets nothing any more: a newer list is not confirmed, also not
	// when it is repeated, until the standby is back.
	if err := standby.Do(t.Context(), "REPLICAOF", "NO", "ONE").Err(); err != nil {
		t.Fatal(err)
	}
	acl.Version = 2
	for range 2 {
		if confirmed() {
			t.Error("confirmed, but the standby does not have it")
		}
	}
	same(t, "version of the standby", version(), "1")
	if err := standby.Do(t.Context(), "REPLICAOF", "127.0.0.1", "6379").Err(); err != nil {
		t.Fatal(err)
	}
	testkit.Eventually(t, 20*time.Second, "the standby to confirm again", confirmed)
	same(t, "version of the standby", version(), "2")
}

func testCompare(t *testing.T, e *env) {
	a, b, c := e.newUser(t), e.newUser(t), e.newUser(t)
	a.send("PUT", "/v1/blocks/"+b.user, nil).want(t, 204, "")
	b.send("PUT", "/v1/blocks/"+a.user, nil).want(t, 204, "")
	key := "acl:user:"
	e.raw.HDel(t.Context(), key+a.user, b.user)     // same version, wrong list
	e.raw.HSet(t.Context(), key+b.user, "_v", 1000) // a version that PostgreSQL never gave
	e.raw.HDel(t.Context(), key+b.user, a.user)
	e.raw.Del(t.Context(), key+c.user)
	if err := e.acl.Compare(t.Context()); err != nil {
		t.Fatal(err)
	}
	same(t, "a blocks b", e.aclField(t, a.user, b.user), "1")
	same(t, "b blocks a", e.aclField(t, b.user, a.user), "1")
	same(t, "c", e.aclField(t, c.user, "_s"), "active")
}

func testProfiles(t *testing.T, e *env) {
	a, b := e.newUser(t), e.newUser(t)
	e.events(t)
	photo, next := uuid.NewString(), uuid.NewString()
	r := a.send("PATCH", "/v1/me", dict{"display_name": " Asha ", "avatar_file_id": photo}).want(t, 200, "")
	same(t, "display_name", r.text("display_name"), "Asha")
	read := func() dict {
		t.Helper()
		list := b.send("GET", "/v1/users?ids="+a.user+","+uuid.NewString()+","+a.user, nil).want(t, 200, "").Body["profiles"].([]any)
		same(t, "profiles", len(list), 1)
		return list[0].(dict)
	}
	same(t, "avatar", read()["avatar_file_id"], any(photo))
	if _, shown := read()["phone"]; shown {
		t.Error("a profile shows the phone number to others")
	}
	a.send("PATCH", "/v1/me", dict{"about": "hi"}).want(t, 200, "")
	a.send("PATCH", "/v1/me", dict{"about": "hi"}).want(t, 200, "") // no change, no event
	a.send("PATCH", "/v1/me", dict{"avatar_file_id": next}).want(t, 200, "")
	same(t, "avatar", read()["avatar_file_id"], any(next)) // the cache follows
	a.send("PATCH", "/v1/me", dict{"avatar_file_id": nil}).want(t, 200, "")
	same(t, "avatar", read()["avatar_file_id"], nil)
	same(t, "about", read()["about"], any("hi"))

	// Not a photo that this user may use: nothing of the change is saved.
	bad := uuid.New()
	e.files.unusable.Store(user.FileID{UUID: bad}, true)
	change := dict{"about": "lost", "avatar_file_id": bad.String()}
	a.send("PATCH", "/v1/me", change).want(t, 400, "invalid")
	e.files.down.Store(true)
	a.send("PATCH", "/v1/me", change).want(t, 503, "unavailable")
	a.send("PATCH", "/v1/me", dict{"avatar_file_id": nil}).want(t, 200, "") // needs no check
	e.files.down.Store(false)
	same(t, "about", read()["about"], any("hi"))

	var avatars []string
	for _, event := range e.events(t) {
		p := event.GetProfileChanged()
		avatars = append(avatars, p.PreviousAvatarFileId+">"+p.AvatarFileId)
	}
	// An unchanged photo is not named as previous: Media would delete it.
	same(t, "photos in events", strings.Join(avatars, " "), ">"+photo+" >"+photo+" "+photo+">"+next+" "+next+">")

	// From PostgreSQL when the cache is empty, and from the cache afterwards.
	e.raw.Del(t.Context(), "profile:"+a.user)
	same(t, "display_name", read()["display_name"], any("Asha"))
	if ttl := e.raw.TTL(t.Context(), "profile:"+a.user).Val(); ttl <= 0 || ttl > time.Hour {
		t.Errorf("cached for %v", ttl)
	}
}

func testDeleteAccount(t *testing.T, e *env) {
	a, b := e.newUser(t), e.newUser(t)
	w := a.linkWebsite(t)
	a.send("PATCH", "/v1/me", dict{"display_name": "Asha"}).want(t, 200, "")
	a.send("PUT", "/v1/blocks/"+b.user, nil).want(t, 204, "")
	a.send("POST", "/v1/contacts/match", dict{"phones": []string{b.phone}}).want(t, 200, "")
	b.send("GET", "/v1/users?ids="+a.user, nil).want(t, 200, "")

	del := func(challenge, code string) reply {
		return a.send("DELETE", "/v1/account", dict{"challenge_id": challenge, "code": code})
	}
	// A login code cannot delete, and a delete code cannot log in.
	loginChallenge := a.askCode().want(t, 202, "").text("challenge_id")
	del(loginChallenge, e.sms.code(a.phone)).want(t, 410, "expired")
	challenge := a.send("POST", "/v1/account/delete-code", nil).want(t, 202, "").text("challenge_id")
	code := e.sms.code(a.phone)
	e.secret(code)
	a.verify(challenge, code, false).want(t, 410, "expired")
	a.send("POST", "/v1/account/delete-code", nil).want(t, 429, "otp_limit") // the same limit

	del(challenge, wrong(code)).want(t, 400, "wrong_code")
	a.send("GET", "/v1/me", nil).want(t, 200, "")
	e.events(t)
	e.redis.down.Store(true)
	del(challenge, code).want(t, 503, "unavailable") // deleted, but not confirmed
	e.redis.down.Store(false)
	if err := e.acl.Repair(t.Context()); err != nil {
		t.Fatal(err)
	}
	same(t, "events", strings.Join(describe(e.events(t)), ", "), "deleted")
	same(t, "state in Redis", e.aclField(t, a.user, "_s"), "deleted")
	same(t, "block in Redis", e.aclField(t, a.user, b.user), "")
	for table, column := range map[string]string{"phone_numbers": "user_id", "devices": "user_id", "blocks": "user_id", "contact_checks": "user_id"} {
		same(t, table, query[int](t, e, `SELECT count(*) FROM `+table+` WHERE `+column+` = $1`, a.user), 0)
	}
	same(t, "row", query[string](t, e, `SELECT state || display_name || about FROM users WHERE id = $1`, a.user), "deleted")
	a.send("GET", "/v1/me", nil).want(t, 401, "unauthenticated")
	for _, c := range []*client{a, &w.client} {
		same(t, "reason", c.refreshWith(c.refresh).want(t, 401, "session_ended").errorField("reason"), any("account_deleted"))
	}
	list := b.send("GET", "/v1/users?ids="+a.user, nil).want(t, 200, "").Body["profiles"].([]any)
	same(t, "profiles", len(list), 0)

	// The number is free and gives a new account.
	e.clock.Advance(time.Hour)
	again := a.again()
	same(t, "new_user", again.login(t, false).Body["new_user"], any(true))
	if again.user == a.user {
		t.Error("the deleted account came back")
	}
}

func testDeleteOtherAccount(t *testing.T, e *env) {
	a := e.newUser(t)
	challenge := a.send("POST", "/v1/account/delete-code", nil).want(t, 202, "").text("challenge_id")
	// The same app logs in with another number and uses the code from before.
	b := e.newPhone()
	b.install = a.install
	b.login(t, false)
	b.send("DELETE", "/v1/account", dict{"challenge_id": challenge, "code": e.sms.code(a.phone)}).want(t, 410, "expired")
	same(t, "active users", query[int](t, e, `SELECT count(*) FROM users WHERE state = 'active'`), 2)
}

func testRPC(t *testing.T, e *env) {
	a, b := e.newUser(t), e.newUser(t)
	a.send("PATCH", "/v1/me", dict{"display_name": "Asha"}).want(t, 200, "")
	a.send("PUT", "/v1/blocks/"+b.user, nil).want(t, 204, "")
	ctx := t.Context()

	e.raw.Del(ctx, "acl:user:"+a.user)
	acl, err := e.rpc.LoadUserAcl(ctx, &userv1.LoadUserAclRequest{UserId: a.user})
	if err != nil {
		t.Fatal(err)
	}
	same(t, "blocked", strings.Join(acl.BlockedUserIds, ","), b.user)
	same(t, "state", acl.State, userv1.UserState_USER_STATE_ACTIVE)
	same(t, "filled", e.aclField(t, a.user, b.user), "1")
	same(t, "version", e.aclField(t, a.user, "_v"), strconv.FormatInt(acl.Version, 10))
	_, err = e.rpc.LoadUserAcl(ctx, &userv1.LoadUserAclRequest{UserId: uuid.NewString()})
	same(t, "unknown user", status.Code(err), codes.NotFound)
	_, err = e.rpc.LoadUserAcl(ctx, &userv1.LoadUserAclRequest{UserId: "x"})
	same(t, "bad id", status.Code(err), codes.InvalidArgument)
	e.redis.down.Store(true)
	_, err = e.rpc.LoadUserAcl(ctx, &userv1.LoadUserAclRequest{UserId: a.user})
	same(t, "Redis down", status.Code(err), codes.Unavailable)
	e.redis.down.Store(false)

	states, err := e.rpc.CheckUsers(ctx, &userv1.CheckUsersRequest{UserIds: []string{a.user, uuid.NewString()}})
	if err != nil {
		t.Fatal(err)
	}
	same(t, "known users", len(states.States), 1)
	_, err = e.rpc.CheckUsers(ctx, &userv1.CheckUsersRequest{UserIds: make([]string, 1025)})
	same(t, "too many", status.Code(err), codes.InvalidArgument)

	profiles, err := e.rpc.GetProfiles(ctx, &userv1.GetProfilesRequest{UserIds: []string{a.user}})
	if err != nil {
		t.Fatal(err)
	}
	same(t, "name", profiles.Profiles[0].DisplayName, "Asha")

	e.chat.set(true, nil)
	a.approve(e.newWebsite(t)).want(t, 503, "unavailable")
	devices, err := e.rpc.ListDevices(ctx, &userv1.ListDevicesRequest{UserId: a.user})
	if err != nil {
		t.Fatal(err)
	}
	same(t, "devices", len(devices.Devices), 2)
	same(t, "second", devices.Devices[1].State, userv1.DeviceState_DEVICE_STATE_PENDING)
	same(t, "kind", devices.Devices[1].Kind, commonv1.DeviceKind_DEVICE_KIND_WEB)
}

func (s *servers) kafkaClient(t *testing.T, options ...kgo.Opt) *kgo.Client {
	t.Helper()
	client, err := kgo.NewClient(append(options, kgo.SeedBrokers(s.kafka), kgo.RecordDeliveryTimeout(5*time.Second))...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	return client
}

func (s *servers) createTopics(t *testing.T, topics ...string) {
	t.Helper()
	if _, err := kadm.NewClient(s.kafkaClient(t)).CreateTopics(t.Context(), 3, 1, nil, topics...); err != nil {
		t.Fatal(err)
	}
}

// start runs a component until the test ends, and waits for it.
func start(t *testing.T, run func(context.Context)) (stop func()) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); run(ctx) }()
	stop = func() { cancel(); <-done }
	t.Cleanup(stop)
	return stop
}

func testRelay(t *testing.T, e *env) {
	e.createTopics(t, postgres.TopicUserEvents)
	relay := events.NewRelay(e.db, e.kafkaClient(t), e.telemetry, e.log)
	e.onEvent = relay.Wake
	a := e.newUser(t)
	for range 3 {
		a.send("PUT", "/v1/blocks/"+a.device, nil).want(t, 204, "")
		a.send("DELETE", "/v1/blocks/"+a.device, nil).want(t, 204, "")
	}
	start(t, relay.Run)
	a.send("PATCH", "/v1/me", dict{"display_name": "Asha"}).want(t, 200, "")

	reader := e.kafkaClient(t, kgo.ConsumeTopics(postgres.TopicUserEvents), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	var got []*userv1.UserEvent
	seen := map[string]bool{}
	for len(got) < 8 {
		fetches := reader.PollFetches(ctx)
		if ctx.Err() != nil {
			t.Fatalf("only %d of 8 events arrived", len(got))
		}
		for _, r := range fetches.Records() {
			if string(r.Key) != a.user {
				continue
			}
			event := &userv1.UserEvent{}
			if err := proto.Unmarshal(r.Value, event); err != nil {
				t.Fatal(err)
			}
			if seen[event.Meta.EventId] {
				t.Error("an event was sent twice")
			}
			seen[event.Meta.EventId] = true
			if len(r.Headers) == 0 || r.Headers[0].Key != "traceparent" {
				t.Error("an event has no trace")
			}
			got = append(got, event)
		}
	}
	same(t, "events", strings.Join(describe(got), ", "), "linked "+a.device+", blocks, blocks, blocks, blocks, blocks, blocks, profile")
	for i := 1; i < 7; i++ {
		same(t, "version", got[i].Meta.Version, int64(i+1))
	}
	testkit.Eventually(t, 5*time.Second, "an empty outbox", func() bool {
		return query[int](t, e, `SELECT count(*) FROM outbox`) == 0
	})
}

func testTransferClosed(t *testing.T, e *env) {
	const failed = "failed.user"
	e.createTopics(t, events.TopicMediaEvents, failed)
	old := e.newUser(t)
	next := old.again()
	next.login(t, true)
	web := old.linkWebsite(t)

	send := func(key string, value []byte) {
		t.Helper()
		err := e.kafkaClient(t).ProduceSync(t.Context(), &kgo.Record{Topic: events.TopicMediaEvents, Key: []byte(key), Value: value}).FirstErr()
		if err != nil {
			t.Fatal(err)
		}
	}
	closed := func(user, to string, kind commonv1.DeviceKind) []byte {
		t.Helper()
		value, err := proto.Marshal(&mediav1.MediaEvent{UserId: user, Change: &mediav1.MediaEvent_TransferClosed{
			TransferClosed: &mediav1.TransferClosed{FromDeviceId: old.device, ToDeviceId: to, ToKind: kind}}})
		if err != nil {
			t.Fatal(err)
		}
		return value
	}
	// These three must not stop the ones behind them.
	send(old.user, []byte("not protobuf"))
	send(old.user, closed(old.user, "x", commonv1.DeviceKind_DEVICE_KIND_PHONE))
	send(old.user, closed(old.user, web.device, commonv1.DeviceKind_DEVICE_KIND_WEB))
	for range 2 {
		send(old.user, closed(old.user, next.device, commonv1.DeviceKind_DEVICE_KIND_PHONE))
	}

	group := func() *kgo.Client {
		return e.kafkaClient(t, kgo.ConsumerGroup(events.GroupMediaEvents), kgo.ConsumeTopics(events.TopicMediaEvents),
			kgo.DisableAutoCommit(), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	}
	stop := start(t, events.NewConsumer(group(), e.logins, e.telemetry, e.log).Run)
	testkit.Eventually(t, 20*time.Second, "the old phone to be logged out", func() bool {
		return old.send("GET", "/v1/me", nil).Status == 401
	})
	next.send("GET", "/v1/me", nil).want(t, 200, "")
	web.send("GET", "/v1/me", nil).want(t, 200, "")

	reader := e.kafkaClient(t, kgo.ConsumeTopics(failed), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	for given := 0; given < 2; {
		fetches := reader.PollFetches(ctx)
		if ctx.Err() != nil {
			t.Fatalf("only %d of 2 records are in %s", given, failed)
		}
		for _, r := range fetches.Records() {
			var record commonv1.FailedRecord
			if err := proto.Unmarshal(r.Value, &record); err != nil {
				t.Fatal(err)
			}
			same(t, "topic", record.Topic, events.TopicMediaEvents)
			given++
		}
	}
	admin := kadm.NewClient(e.kafkaClient(t))
	testkit.Eventually(t, 10*time.Second, "all offsets to be committed", func() bool {
		offsets, err := admin.FetchOffsets(t.Context(), events.GroupMediaEvents)
		var sum int64
		offsets.Each(func(o kadm.OffsetResponse) { sum += max(o.At, 0) })
		return err == nil && sum == 5
	})
	stop()
}

func testCleanup(t *testing.T, e *env) {
	c := e.newUser(t)
	c.send("POST", "/v1/contacts/match", dict{"phones": []string{c.phone}}).want(t, 200, "")
	d := e.newPhone()
	challenge := d.askCode().text("challenge_id")
	for range 3 {
		d.verify(challenge, wrong(e.sms.code(d.phone)), false)
	}
	count := func() [3]int {
		return [3]int{query[int](t, e, `SELECT count(*) FROM otp_challenges`), query[int](t, e, `SELECT count(*) FROM install_waits`),
			query[int](t, e, `SELECT count(*) FROM contact_checks`)}
	}
	now := e.clock.Now()
	clean := func(before time.Time) {
		t.Helper()
		if err := e.db.Cleanup(t.Context(), before, before, before); err != nil {
			t.Fatal(err)
		}
	}
	clean(now.Add(-48 * time.Hour))
	same(t, "rows kept", count(), [3]int{2, 1, 1})
	clean(now.Add(48 * time.Hour))
	same(t, "rows left", count(), [3]int{})
}

func testLock(t *testing.T, e *env) {
	other, err := postgres.Open(e.dsn, e.telemetry, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(other.Close)
	try := func(db *postgres.DB, fn func()) bool {
		t.Helper()
		held, err := db.WithLock(t.Context(), postgres.LockCleanup, func(context.Context, *postgres.Conn) error { fn(); return nil })
		if err != nil {
			t.Fatal(err)
		}
		return held
	}
	same(t, "first server", try(e.db, func() {
		same(t, "second server at the same time", try(other, func() { t.Error("both ran") }), false)
	}), true)
	same(t, "second server afterwards", try(other, func() {}), true)
}

func testTransactions(t *testing.T, e *env) {
	install := user.InstallID{UUID: uuid.New()}
	write := func(end error) error {
		return e.db.InTx(t.Context(), "test", func(ctx context.Context, tx *postgres.Tx) error {
			if err := tx.SetInstallWait(ctx, install, 1, e.clock.Now()); err != nil {
				return err
			}
			return end
		})
	}
	rows := func() int { return query[int](t, e, `SELECT count(*) FROM install_waits`) }
	refusal := user.Refuse(user.WrongCode, "wrong")
	if err := write(refusal); !errors.Is(err, refusal) {
		t.Errorf("got %v", err)
	}
	same(t, "rows after a refusal", rows(), 0)
	if err := write(postgres.Keep(refusal)); !errors.Is(err, refusal) {
		t.Errorf("got %v", err)
	}
	same(t, "rows after a kept refusal", rows(), 1)
}
