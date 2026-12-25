//go:build integration

package integration

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	mediav1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/media/v1"
	userv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/user/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/media/internal/events"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/testkit"
)

func partPath(transfer string, n int, action string) string {
	return fmt.Sprintf("/v1/transfers/%s/parts/%d/%s", transfer, n, action)
}

// partURL asks for the address of a part.
func (c *client) partURL(t *testing.T, transfer string, n, size int) string {
	t.Helper()
	r := c.send("POST", "/v1/transfers/"+transfer+"/parts", dict{"part": n, "size_bytes": size}).want(t, 200, "")
	return c.e.secretURL(r.text("url"))
}

func (c *client) sendPart(t *testing.T, transfer string, n int, data []byte) {
	t.Helper()
	same(t, "status of the upload", put(t, c.partURL(t, transfer, n, len(data)), bytes.NewReader(data), int64(len(data))), 200)
	c.send("POST", partPath(transfer, n, "complete"), nil).want(t, 204, "")
}

// states shortens a status to "running uploading ready saved".
func (c *client) states(t *testing.T, transfer string) string {
	t.Helper()
	r := c.send("GET", "/v1/transfers/"+transfer, nil).want(t, 200, "")
	words := []string{r.text("state")}
	for _, p := range r.Body["parts"].([]any) {
		words = append(words, p.(map[string]any)["state"].(string))
	}
	return strings.Join(words, " ")
}

func (c *client) toWebsite(t *testing.T, web *client) string {
	t.Helper()
	r := c.send("POST", "/v1/transfers", dict{"to_device_id": web.device}).want(t, 201, "")
	same(t, "state", r.text("state"), "running")
	return r.text("transfer_id")
}

func historyToWebsite(t *testing.T, e *env) {
	phone := e.newUser()
	web := phone.link("web")
	id := phone.toWebsite(t, web)
	same(t, "id of a repeat", phone.toWebsite(t, web), id)
	path := "/v1/transfers/" + id
	sameList(t, "events of the website", e.conn.take(web.device), "started", "started")

	one, two := content(5000), content(70)
	// The storage enforces the size here too.
	address := phone.partURL(t, id, 1, len(one))
	if status := put(t, address, bytes.NewReader(content(5001)), 5001); status != 403 {
		t.Errorf("wrong size: status %d, want 403", status)
	}
	sameList(t, "missing", phone.send("POST", partPath(id, 1, "complete"), nil).want(t, 409, "parts_missing").missing(), 1)
	web.send("GET", partPath(id, 1, "download"), nil).want(t, 404, "not_found")
	phone.sendPart(t, id, 1, one)
	phone.send("POST", partPath(id, 1, "complete"), nil).want(t, 204, "") // a repeat
	phone.send("POST", path+"/parts", dict{"part": 1, "size_bytes": 5000}).want(t, 409, "conflict")

	r := web.send("GET", partPath(id, 1, "download"), nil).want(t, 200, "")
	if _, got, _ := get(t, e.secretURL(r.text("url")), ""); !bytes.Equal(got, one) {
		t.Errorf("part 1 has %d other bytes", len(got))
	}
	for range 2 {
		web.send("POST", partPath(id, 1, "saved"), nil).want(t, 204, "")
	}
	same(t, "object exists", e.objectExists(t, "transfer", "t/"+id+"/1"), false)
	web.send("GET", partPath(id, 1, "download"), nil).want(t, 410, "gone")
	phone.send("POST", partPath(id, 1, "complete"), nil).want(t, 204, "")

	phone.partURL(t, id, 2, len(two))
	sameList(t, "missing", phone.send("POST", path+"/uploaded", dict{"parts": 3}).want(t, 409, "parts_missing").missing(), 2, 3)
	phone.sendPart(t, id, 2, two)
	phone.send("POST", path+"/uploaded", dict{"parts": 1}).want(t, 400, "invalid")
	for range 2 {
		phone.send("POST", path+"/uploaded", dict{"parts": 2}).want(t, 204, "")
	}
	phone.send("POST", path+"/parts", dict{"part": 3, "size_bytes": 10}).want(t, 409, "conflict")
	r = web.send("GET", path, nil).want(t, 200, "")
	same(t, "total", r.number("total"), 2)
	same(t, "states", phone.states(t, id), "uploaded saved ready")
	web.send("POST", path+"/finish", dict{}).want(t, 409, "not_finished")
	web.send("POST", partPath(id, 2, "saved"), nil).want(t, 204, "")
	for range 2 {
		web.send("POST", path+"/finish", nil).want(t, 204, "")
	}
	same(t, "states", phone.states(t, id), "closed saved saved")
	sameList(t, "events", e.closedEvents(t), strings.Join([]string{phone.user, id, phone.device, web.device, "web", "finished"}, " "))
	sameList(t, "events of the phone", e.conn.take(phone.device), "part_saved 1", "part_saved 2", "finished")
	got := e.conn.take(web.device)
	slices.Sort(got)
	sameList(t, "events of the website", slices.Compact(got), "part_ready 1", "part_ready 2", "uploaded")
}

func historyToPhone(t *testing.T, e *env) {
	old := e.newUser()
	phone := old.link("phone")
	r := phone.send("POST", "/v1/transfers", nil).want(t, 201, "")
	same(t, "state", r.text("state"), "waiting")
	id, stale := r.text("transfer_id"), r.text("qr")
	same(t, "expires", r.number("expires_at_ms"), e.clock.Now().Add(5*time.Minute).UnixMilli())
	e.clock.Advance(4 * time.Minute)
	r = phone.send("POST", "/v1/transfers", dict{"to_device_id": ""}).want(t, 201, "")
	same(t, "id of a repeat", r.text("transfer_id"), id)
	qr := r.text("qr")
	for _, code := range []string{stale, qr} {
		_, secret, _ := strings.Cut(code, ".")
		e.secret(secret)
	}

	claim := func(c *client, qr string) reply { return c.send("POST", "/v1/transfers/claim", dict{"qr": qr}) }
	for name, code := range map[string]string{"replaced": stale, "empty": "", "only the id": id, "wrong": id + ".x"} {
		if r := claim(old, code); r.Status != 404 {
			t.Errorf("%s code: %v", name, r)
		}
	}
	claim(phone, qr).want(t, 404, "not_found") // its own code
	claim(e.newUser(), qr).want(t, 404, "not_found")
	claim(old.link("web"), qr).want(t, 403, "phone_only")
	old.send("GET", "/v1/transfers/"+id, nil).want(t, 404, "not_found") // not before the claim
	for range 2 {
		same(t, "state", claim(old, qr).want(t, 200, "").text("state"), "running")
	}
	claim(old.link("phone"), qr).want(t, 404, "not_found") // taken
	r = phone.send("POST", "/v1/transfers", nil).want(t, 201, "")
	if r.text("state") != "running" || r.text("qr") != "" {
		t.Errorf("a claimed transfer got a new code: %v", r.Body["state"])
	}
	old.sendPart(t, id, 1, content(100))
	old.send("POST", "/v1/transfers/"+id+"/uploaded", dict{"parts": 1}).want(t, 204, "")
	phone.send("POST", partPath(id, 1, "saved"), nil).want(t, 204, "")
	phone.send("POST", "/v1/transfers/"+id+"/finish", nil).want(t, 204, "")
	sameList(t, "events", e.closedEvents(t), strings.Join([]string{old.user, id, old.device, phone.device, "phone", "finished"}, " "))

	// A code ends after 5 minutes.
	other := e.newUser()
	next := other.link("phone")
	qr = next.send("POST", "/v1/transfers", nil).want(t, 201, "").text("qr")
	e.clock.Advance(5 * time.Minute)
	claim(other, qr).want(t, 404, "not_found")
}

func ownDevicesOnly(t *testing.T, e *env) {
	phone, stranger := e.newUser(), e.newUser()
	web, second, strangersWeb := phone.link("web"), phone.link("web"), stranger.link("web")
	start := func(c *client, to string) reply { return c.send("POST", "/v1/transfers", dict{"to_device_id": to}) }
	start(phone, strangersWeb.device).want(t, 404, "not_found")
	start(phone, newUUID()).want(t, 404, "not_found")
	start(phone, phone.device).want(t, 404, "not_found") // not a website
	start(web, second.device).want(t, 403, "phone_only")
	web.send("POST", "/v1/transfers", nil).want(t, 403, "phone_only")
	start(&client{e: e, user: phone.user, device: newUUID(), kind: "phone"}, web.device).want(t, 404, "not_found")
	for name, state := range map[string]userv1.DeviceState{
		"pending": userv1.DeviceState_DEVICE_STATE_PENDING, "logged out": userv1.DeviceState_DEVICE_STATE_LOGGED_OUT} {
		device := newUUID()
		e.users.add(phone.user, device, commonv1.DeviceKind_DEVICE_KIND_WEB, state)
		if r := start(phone, device); r.Status != 404 {
			t.Errorf("%s: %v", name, r)
		}
	}

	id := phone.toWebsite(t, web)
	phone.sendPart(t, id, 1, content(10))
	path := "/v1/transfers/" + id
	requests := []struct {
		method, path string
		body         any
	}{
		{"GET", path, nil},
		{"POST", path + "/parts", dict{"part": 2, "size_bytes": 10}},
		{"POST", partPath(id, 1, "complete"), nil},
		{"POST", path + "/uploaded", dict{"parts": 1}},
		{"GET", partPath(id, 1, "download"), nil},
		{"POST", partPath(id, 1, "saved"), nil},
		{"POST", path + "/finish", dict{"skipped": true}},
	}
	// Also with the id of the right device but another user.
	forged := &client{e: e, user: stranger.user, device: web.device, kind: "web"}
	for _, r := range requests {
		for _, c := range []*client{stranger, strangersWeb, second, forged} {
			c.send(r.method, r.path, r.body).want(t, 404, "not_found")
		}
	}
	for _, r := range requests[1:4] {
		web.send(r.method, r.path, r.body).want(t, 403, "forbidden")
	}
	for _, r := range requests[4:] {
		phone.send(r.method, r.path, r.body).want(t, 403, "forbidden")
	}
	same(t, "states", phone.states(t, id), "running ready")
}

func transferSlowsDown(t *testing.T, e *env) {
	phone := e.newUser()
	web := phone.link("web")
	id := phone.toWebsite(t, web)
	ask := func(n int, size int64) reply {
		return phone.send("POST", "/v1/transfers/"+id+"/parts", dict{"part": n, "size_bytes": size})
	}
	ask(1, 100<<20+1).want(t, 400, "too_large")
	ask(1, 0).want(t, 400, "invalid")
	ask(0, 1).want(t, 400, "invalid")
	replies := make([]reply, 14)
	var wg sync.WaitGroup
	for i := range replies {
		wg.Go(func() { replies[i] = ask(i+1, 100<<20) })
	}
	wg.Wait()
	allowed := 0
	first := 0
	for i, r := range replies {
		if r.Status == 200 {
			allowed++
			first = i + 1
		} else {
			r.want(t, 409, "slow_down")
		}
	}
	same(t, "parts allowed at once", allowed, 10)
	ask(first, 20).want(t, 200, "") // one that waits already, now smaller
	phone.sendPart(t, id, first, content(20))
	ask(99, 20).want(t, 409, "slow_down")
	web.send("POST", partPath(id, first, "saved"), nil).want(t, 204, "")
	ask(99, 20).want(t, 200, "")
}

func transferStopped(t *testing.T, e *env) {
	phone := e.newUser()
	web := phone.link("web")
	id := phone.toWebsite(t, web)
	address := phone.partURL(t, id, 1, 10)
	put(t, address, bytes.NewReader(content(10)), 10)
	e.parts.fail("size", "")
	phone.send("POST", partPath(id, 1, "complete"), nil).want(t, 503, "unavailable")
	e.parts.fail("", "")
	same(t, "states", phone.states(t, id), "running uploading")
	phone.send("POST", partPath(id, 1, "complete"), nil).want(t, 204, "")
	for _, step := range []struct{ before, after string }{{"delete", ""}, {"", "delete"}} {
		e.parts.fail(step.before, step.after)
		web.send("POST", partPath(id, 1, "saved"), nil).want(t, 503, "unavailable")
		same(t, "states", web.states(t, id), "running ready")
	}
	e.parts.fail("", "")
	web.send("POST", partPath(id, 1, "saved"), nil).want(t, 204, "")

	// The storage is down when the transfer ends: the parts are deleted later.
	phone.sendPart(t, id, 2, content(10))
	e.parts.fail("delete", "")
	web.send("POST", "/v1/transfers/"+id+"/finish", dict{"skipped": true}).want(t, 204, "")
	same(t, "object exists", e.objectExists(t, "transfer", "t/"+id+"/2"), true)
	e.parts.fail("", "")
	if err := e.transfers.Clean(t.Context()); err != nil {
		t.Fatal(err)
	}
	same(t, "object exists", e.objectExists(t, "transfer", "t/"+id+"/2"), false)
}

func transferSkipped(t *testing.T, e *env) {
	phone := e.newUser()
	web := phone.link("web")
	id := phone.toWebsite(t, web)
	phone.sendPart(t, id, 1, content(10))
	for range 2 {
		web.send("POST", "/v1/transfers/"+id+"/finish", dict{"skipped": true}).want(t, 204, "")
	}
	same(t, "object exists", e.objectExists(t, "transfer", "t/"+id+"/1"), false)
	web.send("GET", partPath(id, 1, "download"), nil).want(t, 404, "not_found")
	phone.send("POST", "/v1/transfers/"+id+"/parts", dict{"part": 2, "size_bytes": 10}).want(t, 409, "conflict")
	sameList(t, "events of the phone", e.conn.take(phone.device), "cancelled")
	sameList(t, "events", e.closedEvents(t), strings.Join([]string{phone.user, id, phone.device, web.device, "web", "skipped"}, " "))
	if next := phone.toWebsite(t, web); next == id {
		t.Error("a closed transfer was opened again")
	}
	// Nothing to copy.
	empty := phone.toWebsite(t, web)
	phone.send("POST", "/v1/transfers/"+empty+"/uploaded", dict{"parts": 0}).want(t, 204, "")
	web.send("POST", "/v1/transfers/"+empty+"/finish", nil).want(t, 204, "")
}

func transferExpires(t *testing.T, e *env) {
	old := e.newUser()
	web, phone := old.link("web"), old.link("phone")
	used := old.toWebsite(t, web)
	old.sendPart(t, used, 1, content(10))
	waiting := phone.send("POST", "/v1/transfers", nil).want(t, 201, "").text("transfer_id")
	clean := func() {
		t.Helper()
		if err := e.transfers.Clean(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	e.clock.Advance(6 * day)
	web.states(t, used) // any request counts
	e.clock.Advance(day + time.Second)
	clean()
	sameList(t, "events", e.closedEvents(t), strings.Join([]string{old.user, waiting, "", phone.device, "phone", "expired"}, " "))
	same(t, "states", old.states(t, used), "running ready")
	e.clock.Advance(7*day + time.Second)
	clean()
	clean()
	same(t, "number of events", len(e.closedEvents(t)), 1)
	same(t, "object exists", e.objectExists(t, "transfer", "t/"+used+"/1"), false)
}

func deviceRemoved(t *testing.T, e *env) {
	phone := e.newUser()
	web, other := phone.link("web"), phone.link("web")
	first, second := phone.toWebsite(t, web), phone.toWebsite(t, other)
	phone.sendPart(t, first, 1, content(10))
	remove := func(user, device string) {
		e.userEvent(t, &userv1.UserEvent{UserId: user, Change: &userv1.UserEvent_DeviceRemoved{
			DeviceRemoved: &userv1.DeviceRemoved{DeviceId: device}}})
	}
	remove(e.newUser().user, web.device) // not their device
	same(t, "number of events", len(e.closedEvents(t)), 0)
	for range 2 {
		remove(phone.user, web.device)
	}
	sameList(t, "events", e.closedEvents(t), strings.Join([]string{phone.user, first, phone.device, web.device, "web", "skipped"}, " "))
	same(t, "object exists", e.objectExists(t, "transfer", "t/"+first+"/1"), false)
	sameList(t, "events of the phone", e.conn.take(phone.device), "cancelled")
	remove(phone.user, phone.device)
	same(t, "number of events", len(e.closedEvents(t)), 1)
	same(t, "states", other.states(t, second), "closed")
}

func oldFileAgain(t *testing.T, e *env) {
	phone, stranger := e.newUser(), e.newUser()
	web := phone.link("web")
	phone.link("phone") // a new phone, without the old files
	file, message := uuid.NewString(), newUUID()
	e.secret(file)
	ask := func(c *client) reply {
		return c.send("POST", "/v1/media/requests", dict{"file_id": file, "message_id": message})
	}
	ask(phone).want(t, 403, "forbidden")
	e.conn.setOffline(phone.device, true)
	ask(web).want(t, 409, "phone_offline")
	e.conn.setOffline(phone.device, false)
	id := ask(web).want(t, 202, "").text("request_id")
	same(t, "id of a repeat", ask(web).want(t, 202, "").text("request_id"), id)
	wanted := strings.Join([]string{"requested", id, file, message}, " ")
	sameList(t, "events of the phone", e.conn.take(phone.device), wanted, wanted)
	path := "/v1/media/requests/" + id
	same(t, "state", web.send("GET", path, nil).want(t, 200, "").text("state"), "waiting")

	stranger.send("GET", path, nil).want(t, 404, "not_found")
	stranger.send("POST", path+"/done", dict{"file_id": nil}).want(t, 404, "not_found")
	web.send("POST", path+"/done", dict{"file_id": nil}).want(t, 403, "phone_only")
	for _, bad := range []string{uuid.NewString(), stranger.newFile(t, "photo"), phone.start(t, "photo", 10)} {
		phone.send("POST", path+"/done", dict{"file_id": bad}).want(t, 400, "invalid")
	}
	again := phone.newFile(t, "photo")
	phone.send("POST", path+"/done", dict{"file_id": again}).want(t, 204, "")
	phone.send("POST", path+"/done", dict{"file_id": nil}).want(t, 204, "") // the first answer stays
	r := web.send("GET", path, nil).want(t, 200, "")
	if r.text("state") != "ready" || r.text("file_id") != again {
		t.Errorf("state %q with another file", r.text("state"))
	}
	ready := strings.Join([]string{"ready", id, again}, " ")
	sameList(t, "events of the website", e.conn.take(web.device), ready, ready)

	id = ask(web).want(t, 202, "").text("request_id")
	phone.send("POST", "/v1/media/requests/"+id+"/done", nil).want(t, 204, "")
	same(t, "state", web.send("GET", "/v1/media/requests/"+id, nil).want(t, 200, "").text("state"), "failed")
	sameList(t, "events of the website", e.conn.take(web.device), "ready "+id+" ")
	e.clock.Advance(day + time.Second)
	if err := e.requests.Clean(t.Context()); err != nil {
		t.Fatal(err)
	}
	web.send("GET", "/v1/media/requests/"+id, nil).want(t, 404, "not_found")
}

func (e *env) kafkaClient(t *testing.T, options ...kgo.Opt) *kgo.Client {
	t.Helper()
	client, err := kgo.NewClient(append([]kgo.Opt{kgo.SeedBrokers(e.kafka)}, options...)...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	return client
}

func (e *env) createTopics(t *testing.T, topics ...string) {
	t.Helper()
	created, err := kadm.NewClient(e.kafkaClient(t)).CreateTopics(t.Context(), 1, 1, nil, topics...)
	if err == nil {
		err = created.Error()
	}
	if err != nil {
		t.Fatal(err)
	}
}

// run starts background work and stops it when the test ends.
func run(t *testing.T, work func(context.Context)) (stop func()) {
	ctx, cancel := context.WithCancel(context.WithoutCancel(t.Context()))
	done := make(chan struct{})
	go func() { defer close(done); work(ctx) }()
	stop = func() { cancel(); <-done }
	t.Cleanup(stop)
	return stop
}

func throughKafka(t *testing.T, e *env) {
	links, failed := events.TopicMediaLinks, "failed.media"
	e.createTopics(t, links, failed)
	c := e.newUser()
	id, message := c.newFile(t, "photo"), newUUID()
	producer := e.kafkaClient(t)
	send := func(value []byte) {
		t.Helper()
		if err := producer.ProduceSync(t.Context(), &kgo.Record{Topic: links, Key: []byte(message), Value: value}).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}
	add := encode(t, &chatv1.MediaLinkChanged{Op: chatv1.MediaLinkOp_MEDIA_LINK_OP_ADD, MessageId: message, FileId: id, AtMs: 1})
	send(add)
	send([]byte("not a record"))
	send(encode(t, &chatv1.MediaLinkChanged{Op: chatv1.MediaLinkOp_MEDIA_LINK_OP_REMOVE, MessageId: message}))
	consume := func() (stop func()) {
		client := e.kafkaClient(t, kgo.ConsumerGroup(events.GroupMediaLinks), kgo.ConsumeTopics(links),
			kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()), kgo.DisableAutoCommit())
		stopRun := run(t, events.NewConsumer(client, producer, events.HandleLinks(e.files), e.telemetry, e.log).Run)
		return func() { stopRun(); client.Close() }
	}
	stop := consume()
	removed := func() bool {
		return query[bool](t, e, `SELECT EXISTS (SELECT FROM file_links WHERE message_id = $1 AND removed_at IS NOT NULL)`, message)
	}
	testkit.Eventually(t, 30*time.Second, "the link to be removed", removed)
	reader := e.kafkaClient(t, kgo.ConsumeTopics(failed), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	var record commonv1.FailedRecord
	if err := proto.Unmarshal(reader.PollRecords(ctx, 1).Records()[0].Value, &record); err != nil {
		t.Fatal(err)
	}
	if record.Topic != links || string(record.Value) != "not a record" || record.Offset != 1 {
		t.Errorf("failed record of %s, offset %d", record.Topic, record.Offset)
	}
	admin := kadm.NewClient(producer)
	testkit.Eventually(t, 30*time.Second, "the commit", func() bool {
		offsets, err := admin.FetchOffsets(t.Context(), events.GroupMediaLinks)
		o, ok := offsets.Lookup(links, 0)
		return err == nil && ok && o.At == 3
	})
	stop()
}

func outboxReachesKafka(t *testing.T, e *env) {
	e.createTopics(t, "media.events")
	phone := e.newUser()
	web := phone.link("web")
	relay := events.NewRelay(e.db, e.kafkaClient(t), e.telemetry, e.log)
	wake := relay.Wake
	e.onEvent.Store(&wake)
	run(t, relay.Run)
	id := phone.toWebsite(t, web)
	web.send("POST", "/v1/transfers/"+id+"/finish", dict{"skipped": true}).want(t, 204, "")
	reader := e.kafkaClient(t, kgo.ConsumeTopics("media.events"), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	records := reader.PollRecords(ctx, 1).Records()
	if len(records) != 1 || string(records[0].Key) != phone.user {
		t.Fatalf("%d records", len(records))
	}
	var event mediav1.MediaEvent
	if err := proto.Unmarshal(records[0].Value, &event); err != nil {
		t.Fatal(err)
	}
	same(t, "event", describeClosed(&event), strings.Join([]string{phone.user, id, phone.device, web.device, "web", "skipped"}, " "))
	testkit.Eventually(t, 10*time.Second, "an empty outbox", func() bool { return query[int](t, e, `SELECT count(*) FROM outbox`) == 0 })
}
