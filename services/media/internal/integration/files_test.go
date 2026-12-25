//go:build integration

package integration

import (
	"bytes"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	mediav1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/media/v1"
	userv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/user/v1"
)

func TestMedia(t *testing.T) {
	s := startServers(t)
	for name, test := range map[string]func(*testing.T, *env){
		"upload is resumed":                 uploadIsResumed,
		"storage refuses other sizes":       storageRefusesOtherSizes,
		"size limits":                       sizeLimits,
		"same key":                          sameKey,
		"complete at the same time":         completeAtTheSameTime,
		"stopped at each step of an upload": stoppedUpload,
		"upload removed by the storage":     uploadRemovedByStorage,
		"uploads of others":                 uploadsOfOthers,
		"bad requests":                      badRequests,
		"links in any order":                linksInAnyOrder,
		"two messages with one file":        twoMessages,
		"forward while a file is going":     forwardWhileGoing,
		"files expire after 30 days":        filesExpire,
		"unfinished uploads are given up":   unfinishedUploads,
		"deletion is repeated":              deletionIsRepeated,
		"photo in use is kept":              photoInUse,
		"check file":                        checkFile,
		"account deletion":                  accountDeletion,
		"history to a website":              historyToWebsite,
		"history to a new phone":            historyToPhone,
		"only the user's own devices":       ownDevicesOnly,
		"transfer slows down":               transferSlowsDown,
		"transfer stopped at each step":     transferStopped,
		"transfer skipped":                  transferSkipped,
		"transfer expires":                  transferExpires,
		"device removed during a transfer":  deviceRemoved,
		"phone uploads an old file again":   oldFileAgain,
		"events through Kafka":              throughKafka,
		"outbox reaches Kafka":              outboxReachesKafka,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			test(t, s.newEnv(t))
		})
	}
}

func uploadIsResumed(t *testing.T, e *env) {
	c, friend := e.newUser(), e.newUser()
	data := content(2*partSize + 12345)
	r := c.sendWithKey(uuid.NewString(), "POST", "/v1/media", dict{"kind": "video", "size_bytes": len(data)}).want(t, 201, "")
	same(t, "part size", r.number("part_size"), partSize)
	same(t, "part count", r.number("part_count"), 3)
	id := r.text("file_id")
	e.secret(id)
	path := "/v1/media/" + id
	same(t, "version of the file id", uuid.MustParse(id).Version(), 4)

	c.upload(t, id, data, 1, 3)
	r = c.send("GET", path+"/parts", nil).want(t, 200, "")
	same(t, "state", r.text("state"), "uploading")
	sameList(t, "uploaded", numbers(r.Body["uploaded"]), 1, 3)
	sameList(t, "missing", c.send("POST", path+"/complete", nil).want(t, 409, "parts_missing").missing(), 2)
	friend.send("GET", path+"/download", nil).want(t, 410, "gone")

	late := c.partURLs(t, id, 1)[1]
	c.upload(t, id, data, 2)
	for range 2 {
		same(t, "state", c.send("POST", path+"/complete", nil).want(t, 200, "").text("state"), "ready")
	}
	r = c.send("GET", path+"/parts", nil).want(t, 200, "")
	same(t, "state", r.text("state"), "ready")
	sameList(t, "uploaded", numbers(r.Body["uploaded"]), 1, 2, 3)
	c.send("POST", path+"/parts", dict{"parts": []int{1}}).want(t, 409, "conflict")
	same(t, "status of a part after the end", put(t, late, bytes.NewReader(content(partSize)), partSize), 404)

	// Anyone who knows the id may read it, whole or in ranges.
	r = friend.send("GET", path+"/download", nil).want(t, 200, "")
	same(t, "size", r.number("size_bytes"), int64(len(data)))
	same(t, "expires", r.number("expires_at_ms"), e.clock.Now().Add(urlTTL).UnixMilli())
	address := e.secretURL(r.text("url"))
	status, got, header := get(t, address, "")
	if status != 200 || !bytes.Equal(got, data) {
		t.Fatalf("download: status %d, %d bytes", status, len(got))
	}
	same(t, "content type", header.Get("Content-Type"), "application/octet-stream")
	status, got, _ = get(t, address, "bytes=8388600-8388619")
	if status != 206 || !bytes.Equal(got, data[8388600:8388620]) {
		t.Fatalf("range: status %d, %d bytes", status, len(got))
	}
}

// The storage itself must refuse a wrong size, because the app talks to it
// directly.
func storageRefusesOtherSizes(t *testing.T, e *env) {
	c := e.newUser()
	id := c.start(t, "photo", 1000)
	address := c.partURLs(t, id, 1)[1]
	for name, size := range map[string]int64{"smaller": 999, "larger": 1001, "far larger": 20 << 20, "not told": -1} {
		length := size
		if size < 0 {
			length = 1000 // even the right size must be told
		}
		if status := put(t, address, io.LimitReader(bytes.NewReader(content(20<<20)), length), size); status/100 != 4 {
			t.Errorf("%s: status %d, want a refusal", name, status)
		}
	}
	// The address is for this part only.
	same(t, "status for another part", put(t, address+"0", bytes.NewReader(content(1000)), 1000), 403)
	r := c.send("GET", "/v1/media/"+id+"/parts", nil).want(t, 200, "")
	sameList(t, "uploaded", numbers(r.Body["uploaded"]))
	c.send("POST", "/v1/media/"+id+"/complete", nil).want(t, 409, "parts_missing")
	same(t, "status of the right size", put(t, address, bytes.NewReader(content(1000)), 1000), 200)
	c.send("POST", "/v1/media/"+id+"/complete", nil).want(t, 200, "")
}

func sizeLimits(t *testing.T, e *env) {
	c := e.newUser()
	for kind, limit := range map[string]int64{"photo": 16 << 20, "voice": 16 << 20, "avatar": 2 << 20, "video": 100 << 20, "document": 2 << 30} {
		for size, want := range map[int64]string{1: "", limit: "", limit + 1: "too_large", 1 << 62: "too_large", 0: "invalid", -1: "invalid"} {
			r := c.sendWithKey(uuid.NewString(), "POST", "/v1/media", dict{"kind": kind, "size_bytes": size})
			if r.code() != want || (want == "") != (r.Status == 201) || want != "" && r.Status != 400 {
				t.Errorf("%s of %d bytes: %v, want %q", kind, size, r, want)
			}
		}
	}
	same(t, "files", query[int](t, e, `SELECT count(*) FROM files`), 10)
}

func sameKey(t *testing.T, e *env) {
	c, other := e.newUser(), e.newUser()
	key := uuid.NewString()
	ids := make([]string, 8)
	var wg sync.WaitGroup
	for i := range ids {
		wg.Go(func() {
			ids[i] = c.sendWithKey(key, "POST", "/v1/media", dict{"kind": "photo", "size_bytes": 100}).text("file_id")
		})
	}
	wg.Wait()
	for _, id := range ids {
		if id == "" || id != ids[0] {
			t.Fatalf("ids %v, want one id", ids)
		}
	}
	same(t, "unfinished uploads", e.uploads(t, "f/"+ids[0]), 1)
	// The first result stays, and a key belongs to one user.
	r := c.sendWithKey(key, "POST", "/v1/media", dict{"kind": "video", "size_bytes": 90 << 20}).want(t, 201, "")
	same(t, "part count", r.number("part_count"), 1)
	if r := other.sendWithKey(key, "POST", "/v1/media", dict{"kind": "photo", "size_bytes": 100}); r.text("file_id") == ids[0] {
		t.Error("another user got the same file")
	}
	c.upload(t, ids[0], content(100), 1)
	c.send("POST", "/v1/media/"+ids[0]+"/complete", nil).want(t, 200, "")
}

func completeAtTheSameTime(t *testing.T, e *env) {
	c := e.newUser()
	data := content(partSize + 10)
	id := c.start(t, "photo", len(data))
	c.upload(t, id, data, 1, 2)
	replies := make([]reply, 8)
	var wg sync.WaitGroup
	for i := range replies {
		wg.Go(func() { replies[i] = c.send("POST", "/v1/media/"+id+"/complete", nil) })
	}
	wg.Wait()
	for _, r := range replies {
		if r.Status != 200 {
			t.Errorf("complete: %v", r)
		}
	}
	r := c.send("GET", "/v1/media/"+id+"/download", nil).want(t, 200, "")
	if _, got, _ := get(t, e.secretURL(r.text("url")), ""); !bytes.Equal(got, data) {
		t.Errorf("the file has %d other bytes", len(got))
	}
}

func stoppedUpload(t *testing.T, e *env) {
	for _, step := range []struct{ before, after string }{
		{"start", ""}, {"", "start"}, {"complete", ""}, {"", "complete"}, {"size", ""},
	} {
		c := e.newUser()
		key := uuid.NewString()
		begin := func() reply {
			return c.sendWithKey(key, "POST", "/v1/media", dict{"kind": "photo", "size_bytes": 100})
		}
		e.objects.fail(step.before, step.after)
		r := begin()
		if step.before == "start" || step.after == "start" {
			r.want(t, 503, "unavailable")
			e.objects.fail("", "")
			r = begin()
		}
		id := r.want(t, 201, "").text("file_id")
		e.secret(id)
		c.upload(t, id, content(100), 1)
		if r := c.send("POST", "/v1/media/"+id+"/complete", nil); step.after != "complete" && step.before+step.after != "start" {
			r.want(t, 503, "unavailable")
		}
		e.objects.fail("", "")
		c.send("POST", "/v1/media/"+id+"/complete", nil).want(t, 200, "")
		if !c.canDownload(id) {
			t.Errorf("%+v: no download", step)
		}
	}
	// This server stopped after the storage had made the object, and the app asks
	// for the parts instead of completing again.
	c := e.newUser()
	id := c.newFile(t, "photo")
	if _, err := e.sql.Exec(t.Context(), `UPDATE files SET state = 'uploading' WHERE id = $1`, id); err != nil {
		t.Fatal(err)
	}
	same(t, "state", c.send("GET", "/v1/media/"+id+"/parts", nil).want(t, 200, "").text("state"), "ready")
}

func uploadRemovedByStorage(t *testing.T, e *env) {
	c := e.newUser()
	id := c.start(t, "photo", 100)
	c.upload(t, id, content(100), 1)
	upload := query[string](t, e, `SELECT s3_upload_id FROM files WHERE id = $1`, id)
	if err := e.raw.AbortMultipartUpload(t.Context(), "media", "f/"+id, upload); err != nil {
		t.Fatal(err)
	}
	r := c.send("GET", "/v1/media/"+id+"/parts", nil).want(t, 200, "")
	same(t, "state", r.text("state"), "uploading")
	sameList(t, "uploaded", numbers(r.Body["uploaded"]))
	c.upload(t, id, content(100), 1)
	c.send("POST", "/v1/media/"+id+"/complete", nil).want(t, 200, "")
}

func uploadsOfOthers(t *testing.T, e *env) {
	c, other := e.newUser(), e.newUser()
	id := c.start(t, "photo", 100)
	c.upload(t, id, content(100), 1)
	other.send("GET", "/v1/media/"+id+"/parts", nil).want(t, 404, "not_found")
	other.send("POST", "/v1/media/"+id+"/parts", dict{"parts": []int{1}}).want(t, 404, "not_found")
	other.send("POST", "/v1/media/"+id+"/complete", nil).want(t, 404, "not_found")
	other.send("GET", "/v1/media/"+id+"/download", nil).want(t, 410, "gone")
	c.send("POST", "/v1/media/"+id+"/complete", nil).want(t, 200, "")
	other.send("GET", "/v1/media/"+id+"/parts", nil).want(t, 404, "not_found")
}

func badRequests(t *testing.T, e *env) {
	c := e.newUser()
	c.send("POST", "/v1/media", dict{"kind": "photo", "size_bytes": 1}).want(t, 400, "invalid") // no key
	c.sendWithKey(uuid.NewString(), "POST", "/v1/media", dict{"kind": "gif", "size_bytes": 1}).want(t, 400, "invalid")
	c.send("GET", "/v1/media/x/download", nil).want(t, 400, "invalid")
	c.send("GET", "/v1/media/"+uuid.NewString()+"/download", nil).want(t, 410, "gone")
	c.send("GET", "/v1/media/"+uuid.NewString()+"/parts", nil).want(t, 404, "not_found")
	c.send("GET", "/v1/nothing", nil).want(t, 404, "not_found")
	e.send("GET", "/v1/media/"+uuid.NewString()+"/download", nil, nil).want(t, 401, "unauthenticated")
	id := c.start(t, "photo", 100)
	for _, parts := range [][]int{nil, {0}, {2}, {-1}, make([]int, 21)} {
		c.send("POST", "/v1/media/"+id+"/parts", dict{"parts": parts}).want(t, 400, "invalid")
	}
}

func (e *env) link(t *testing.T, message, id string, at time.Time) {
	t.Helper()
	err := e.links(t.Context(), encode(t, &chatv1.MediaLinkChanged{Op: chatv1.MediaLinkOp_MEDIA_LINK_OP_ADD,
		MessageId: message, FileId: id, AtMs: at.UnixMilli()}))
	if err != nil {
		t.Fatal(err)
	}
}

func (e *env) unlink(t *testing.T, message string) {
	t.Helper()
	err := e.links(t.Context(), encode(t, &chatv1.MediaLinkChanged{Op: chatv1.MediaLinkOp_MEDIA_LINK_OP_REMOVE, MessageId: message}))
	if err != nil {
		t.Fatal(err)
	}
}

func (e *env) clean(t *testing.T) {
	t.Helper()
	if err := e.files.Clean(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func (e *env) state(t *testing.T, id string) string {
	t.Helper()
	return query[string](t, e, `SELECT state FROM files WHERE id = $1`, id)
}

func linksInAnyOrder(t *testing.T, e *env) {
	c := e.newUser()
	sent := e.clock.Now().Add(-time.Minute)
	for name, steps := range map[string]string{
		"in order": "+-", "reversed": "-+", "added twice": "++-", "removed twice": "+--", "added again later": "+-+", "all again": "-+-+",
	} {
		id, message := c.newFile(t, "photo"), newUUID()
		for _, step := range steps {
			if step == '+' {
				e.link(t, message, id, sent)
			} else {
				e.unlink(t, message)
			}
		}
		if !query[bool](t, e, `SELECT unlinked_at = $2 FROM files WHERE id = $1`, id, e.clock.Now()) ||
			!query[bool](t, e, `SELECT file_id = $2 AND removed_at IS NOT NULL FROM file_links WHERE message_id = $1`, message, id) {
			t.Errorf("%s: the message still counts", name)
		}
	}
	// A message without a file, or with one that never was here.
	e.unlink(t, newUUID())
	e.link(t, newUUID(), uuid.NewString(), sent)
	const unknown = `SELECT count(*) FROM file_links WHERE file_id IS NULL`
	for _, tt := range []struct {
		wait time.Duration
		left int
	}{{fileTTL, 1}, {2 * unlinkedWait, 0}} {
		e.clock.Advance(tt.wait)
		if err := e.files.ForgetRemoved(t.Context()); err != nil {
			t.Fatal(err)
		}
		same(t, "notes about unknown messages", query[int](t, e, unknown), tt.left)
	}
}

func twoMessages(t *testing.T, e *env) {
	c := e.newUser()
	id, first, second := c.newFile(t, "photo"), newUUID(), newUUID()
	var wg sync.WaitGroup
	wg.Go(func() { e.link(t, first, id, e.clock.Now()) })
	wg.Go(func() { e.link(t, second, id, e.clock.Now()) })
	wg.Wait()
	e.unlink(t, first)
	e.clock.Advance(2 * time.Hour)
	e.clean(t)
	same(t, "state with one message", e.state(t, id), "ready")
	e.unlink(t, second)
	e.clock.Advance(unlinkedWait - time.Second)
	e.clean(t)
	same(t, "state within the hour", e.state(t, id), "ready")
	e.clock.Advance(2 * time.Second)
	e.clean(t)
	same(t, "state after the hour", e.state(t, id), "deleted")
	same(t, "object exists", e.objectExists(t, "media", "f/"+id), false)
	same(t, "links", query[int](t, e, `SELECT count(*) FROM file_links WHERE file_id = $1`, id), 0)
	c.send("GET", "/v1/media/"+id+"/download", nil).want(t, 410, "gone")
	e.link(t, newUUID(), id, e.clock.Now()) // too late, and harmless
	same(t, "state", e.state(t, id), "deleted")
}

func forwardWhileGoing(t *testing.T, e *env) {
	c := e.newUser()
	// The last message is deleted while a forward is on its way.
	id, message := c.newFile(t, "photo"), newUUID()
	e.link(t, message, id, e.clock.Now())
	e.unlink(t, message)
	e.clock.Advance(59 * time.Minute)
	e.link(t, newUUID(), id, e.clock.Now())
	e.clock.Advance(day)
	e.clean(t)
	same(t, "forwarded within the hour", e.state(t, id), "ready")

	// The app may still forward in the last second of the 30 days.
	id = c.newFile(t, "photo")
	e.clock.Advance(fileTTL - time.Second)
	same(t, "download in the last second", c.canDownload(id), true)
	sent := e.clock.Now()
	e.clock.Advance(30 * time.Minute)
	e.clean(t)
	same(t, "download after 30 days", c.canDownload(id), false)
	e.link(t, newUUID(), id, sent)
	e.clean(t)
	same(t, "download after the forward", c.canDownload(id), true)
}

func filesExpire(t *testing.T, e *env) {
	c := e.newUser()
	neverSent, sentLater := c.newFile(t, "photo"), c.newFile(t, "document")
	e.clock.Advance(20 * day)
	e.link(t, newUUID(), sentLater, e.clock.Now())
	e.link(t, newUUID(), sentLater, e.clock.Now().Add(-10*day)) // an older message, late
	e.clock.Advance(10*day + unlinkedWait + time.Second)
	e.clean(t)
	same(t, "never sent", e.state(t, neverSent), "deleted")
	same(t, "object exists", e.objectExists(t, "media", "f/"+neverSent), false)
	same(t, "sent after 20 days", e.state(t, sentLater), "ready")
	e.clock.Advance(20 * day)
	e.clean(t)
	same(t, "30 days after it was sent", e.state(t, sentLater), "deleted")
	c.send("GET", "/v1/media/"+sentLater+"/parts", nil).want(t, 410, "gone")
}

func unfinishedUploads(t *testing.T, e *env) {
	c := e.newUser()
	id := c.start(t, "photo", 100)
	c.upload(t, id, content(100), 1)
	address := c.partURLs(t, id, 1)[1]
	e.clock.Advance(7*day - time.Second)
	e.clean(t)
	same(t, "state", e.state(t, id), "uploading")
	e.clock.Advance(2 * time.Second)
	e.clean(t)
	same(t, "state", e.state(t, id), "deleted")
	same(t, "unfinished uploads", e.uploads(t, "f/"+id), 0)
	same(t, "status of a late part", put(t, address, bytes.NewReader(content(100)), 100), 404)
	c.send("POST", "/v1/media/"+id+"/complete", nil).want(t, 410, "gone")
}

func deletionIsRepeated(t *testing.T, e *env) {
	c := e.newUser()
	for _, step := range []struct{ before, after string }{{"abort", ""}, {"delete", ""}, {"", "delete"}} {
		id := c.newFile(t, "photo")
		e.clock.Advance(fileTTL + unlinkedWait + time.Second)
		e.objects.fail(step.before, step.after)
		if err := e.files.Clean(t.Context()); err == nil {
			t.Errorf("%+v: no error", step)
		}
		same(t, "download", c.canDownload(id), false)
		e.objects.fail("", "")
		e.clean(t)
		same(t, "object exists", e.objectExists(t, "media", "f/"+id), false)
	}
	same(t, "files to erase", query[int](t, e, `SELECT count(*) FROM files WHERE s3_upload_id IS NOT NULL`), 0)
}

func profile(c *client, now, before string) *userv1.UserEvent {
	return &userv1.UserEvent{UserId: c.user, Change: &userv1.UserEvent_ProfileChanged{
		ProfileChanged: &userv1.ProfileChanged{AvatarFileId: now, PreviousAvatarFileId: before}}}
}

func photoInUse(t *testing.T, e *env) {
	c, thief := e.newUser(), e.newUser()
	first, second, photo := c.newFile(t, "avatar"), c.newFile(t, "avatar"), c.newFile(t, "photo")
	e.userEvent(t, profile(c, first, ""))
	e.userEvent(t, profile(c, photo, ""))      // not a profile photo
	e.userEvent(t, profile(thief, second, "")) // not theirs
	e.userEvent(t, profile(thief, "", first))
	e.clock.Advance(fileTTL + unlinkedWait + time.Second)
	e.clean(t)
	same(t, "in use", c.canDownload(first), true)
	same(t, "someone else's", e.state(t, second), "deleted")
	same(t, "another kind", e.state(t, photo), "deleted")

	third := c.newFile(t, "avatar")
	for range 2 {
		e.userEvent(t, profile(c, third, first))
	}
	e.clean(t)
	same(t, "replaced", e.state(t, first), "deleted")
	e.clock.Advance(2 * fileTTL)
	e.clean(t)
	same(t, "the new one", c.canDownload(third), true)
}

func checkFile(t *testing.T, e *env) {
	c, other := e.newUser(), e.newUser()
	avatar, uploading := c.newFile(t, "avatar"), c.start(t, "avatar", 100)
	const kind = mediav1.FileKind_FILE_KIND_AVATAR
	for name, tt := range map[string]struct {
		file, owner string
		kind        mediav1.FileKind
		want        bool
	}{
		"right":        {avatar, c.user, kind, true},
		"uploading":    {uploading, c.user, kind, false},
		"other owner":  {avatar, other.user, kind, false},
		"other kind":   {avatar, c.user, mediav1.FileKind_FILE_KIND_PHOTO, false},
		"no such file": {uuid.NewString(), c.user, kind, false},
	} {
		resp, err := e.rpc.CheckFile(t.Context(), &mediav1.CheckFileRequest{FileId: tt.file, OwnerId: tt.owner, Kind: tt.kind})
		if err != nil || resp.Usable != tt.want {
			t.Errorf("%s: %v, %v, want %v", name, resp, err, tt.want)
		}
	}
	if _, err := e.rpc.CheckFile(t.Context(), &mediav1.CheckFileRequest{FileId: "x"}); err == nil {
		t.Error("a bad id was accepted")
	}
}

func accountDeletion(t *testing.T, e *env) {
	c, friend := e.newUser(), e.newUser()
	web := c.link("web")
	sent, unused, avatar := c.newFile(t, "photo"), c.newFile(t, "photo"), c.newFile(t, "avatar")
	uploading, onTheWay, friends := c.start(t, "photo", 100), c.newFile(t, "photo"), friend.newFile(t, "photo")
	e.link(t, newUUID(), sent, e.clock.Now())
	e.userEvent(t, profile(c, avatar, ""))
	transfer := c.send("POST", "/v1/transfers", dict{"to_device_id": web.device}).want(t, 201, "").text("transfer_id")
	c.sendPart(t, transfer, 1, content(50))
	web.send("POST", "/v1/media/requests", dict{"file_id": sent, "message_id": newUUID()}).want(t, 202, "")

	deleted := &userv1.UserEvent{UserId: c.user, Change: &userv1.UserEvent_UserDeleted{UserDeleted: &userv1.UserDeleted{}}}
	e.userEvent(t, deleted)
	e.link(t, newUUID(), onTheWay, e.clock.Now()) // a message sent just before
	e.userEvent(t, deleted)
	same(t, "part exists", e.objectExists(t, "transfer", "t/"+transfer+"/1"), false)
	same(t, "transfers", query[int](t, e, `SELECT count(*) FROM transfers`), 0)
	same(t, "requests", query[int](t, e, `SELECT count(*) FROM reupload_requests`), 0)
	e.clock.Advance(unlinkedWait + time.Second)
	e.clean(t)
	for _, id := range []string{unused, avatar, uploading} {
		same(t, "state of a file without a message", e.state(t, id), "deleted")
		same(t, "object exists", e.objectExists(t, "media", "f/"+id), false)
	}
	for _, id := range []string{sent, onTheWay, friends} {
		same(t, "download of a file that others use", friend.canDownload(id), true)
	}
}
