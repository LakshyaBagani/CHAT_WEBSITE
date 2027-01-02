//go:build e2e

package e2e

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"fmt"
	"net/http"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/e2e/app"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/e2e/stack"
)

type upload struct {
	FileID    string `json:"file_id"`
	PartSize  int    `json:"part_size"`
	PartCount int    `json:"part_count"`
}

type partURL struct {
	Part      int    `json:"part"`
	URL       string `json:"url"`
	SizeBytes int    `json:"size_bytes"`
}

func randomFile(size int) []byte {
	file := make([]byte, size)
	_, _ = rand.Read(file) // never fails
	return file
}

func startUpload(t testing.TB, d *app.Device, kind string, size int) upload {
	t.Helper()
	var u upload
	check(t, d.DoWith(within(t, soon), app.Request{
		Method: "POST", Path: "/v1/media", Header: http.Header{"Idempotency-Key": {uuid.NewString()}},
		Body: map[string]any{"kind": kind, "size_bytes": size},
	}, &u))
	return u
}

// put uploads some parts of a file.
func (u upload) put(t testing.TB, d *app.Device, file []byte, parts ...int) {
	t.Helper()
	var answer struct {
		URLs []partURL `json:"urls"`
	}
	do(t, d, "POST", "/v1/media/"+u.FileID+"/parts", map[string]any{"parts": parts}, &answer)
	if len(answer.URLs) != len(parts) {
		t.Fatalf("%d addresses for %d parts", len(answer.URLs), len(parts))
	}
	for _, p := range answer.URLs {
		from := (p.Part - 1) * u.PartSize
		putFile(t, p.URL, file[from:from+p.SizeBytes])
	}
}

func putFile(t testing.TB, address string, body []byte) {
	t.Helper()
	status, _, err := backend.Transfer(within(t, slow), "PUT", address, body)
	if err != nil || status != http.StatusOK {
		t.Fatalf("upload: status %d, %v", status, err)
	}
}

func complete(t testing.TB, d *app.Device, u upload) {
	t.Helper()
	do(t, d, "POST", "/v1/media/"+u.FileID+"/complete", nil, nil)
}

func uploadFile(t testing.TB, d *app.Device, kind string, file []byte) string {
	t.Helper()
	u := startUpload(t, d, kind, len(file))
	for part := range u.PartCount {
		u.put(t, d, file, part+1)
	}
	complete(t, d, u)
	return u.FileID
}

func downloadFile(t testing.TB, d *app.Device, fileID string) []byte {
	t.Helper()
	var answer struct {
		URL       string `json:"url"`
		SizeBytes int    `json:"size_bytes"`
	}
	do(t, d, "GET", "/v1/media/"+fileID+"/download", nil, &answer)
	status, file, err := backend.Transfer(within(t, slow), "GET", answer.URL, nil)
	if err != nil || status != http.StatusOK || len(file) != answer.SizeBytes {
		t.Fatalf("download: status %d, %d bytes of %d, %v", status, len(file), answer.SizeBytes, err)
	}
	return file
}

func fileMessage(fileID, kind string, file []byte) app.Content {
	sum := sha256.Sum256(file)
	return app.Content{Media: &app.Media{
		FileID: fileID, Kind: kind, Key: randomFile(32), SHA256: sum[:], SizeBytes: int64(len(file)),
		MimeType: "application/octet-stream", FileName: "file", Preview: randomFile(500), Caption: "look",
	}}
}

func TestSendFile(t *testing.T) {
	alice, bob := pair(t) // before the others, because this test takes long
	t.Parallel()
	toBob := app.Direct(bob.UserID)

	// A document in two parts, with an interruption after the first one.
	file := randomFile(8<<20 + 12345)
	u := startUpload(t, alice.Device, "document", len(file))
	if u.PartCount != 2 {
		t.Fatalf("%d parts, want 2", u.PartCount)
	}
	u.put(t, alice.Device, file, 2)
	wantRefused(t, "completing without part 1", try(t, alice.Device, "POST", "/v1/media/"+u.FileID+"/complete", nil), http.StatusConflict, "parts_missing")
	wantRefused(t, "downloading an unfinished file", try(t, alice.Device, "GET", "/v1/media/"+u.FileID+"/download", nil), http.StatusGone, "gone")
	var state struct {
		State    string `json:"state"`
		Uploaded []int  `json:"uploaded"`
	}
	do(t, alice.Device, "GET", "/v1/media/"+u.FileID+"/parts", nil, &state)
	if state.State != "uploading" || !slices.Equal(state.Uploaded, []int{2}) {
		t.Errorf("after the interruption: %+v", state)
	}
	u.put(t, alice.Device, file, 1)
	complete(t, alice.Device, u)
	complete(t, alice.Device, u) // it can be repeated

	content := fileMessage(u.FileID, "document", file)
	id := send(t, alice.Device, toBob, content)
	got := arrives(t, bob.Device, id).Content.Media
	if got == nil || !bytes.Equal(got.Key, content.Media.Key) || !bytes.Equal(got.Preview, content.Media.Preview) || got.Caption != "look" {
		t.Fatal("the message about the file has changed on the way")
	}
	if sum := sha256.Sum256(downloadFile(t, bob.Device, got.FileID)); !bytes.Equal(sum[:], got.SHA256) {
		t.Error("the checksum of the file does not match")
	}

	// Delete for everyone removes the file. The wait of one hour is skipped.
	send(t, alice.Device, toBob, app.Content{Delete: &app.Delete{TargetID: id}})
	eventually(t, "the delete", func() bool { m, _ := bob.Message(id); return m.Deleted && m.Content.Media == nil })
	if !stack.Local() {
		t.Log("NOT CHECKED: that the file is deleted after an hour")
		return
	}
	eventually(t, "the file to lose its last message", func() bool {
		gone, err := stack.AgeUnlinkedFile(within(t, soon), u.FileID)
		check(t, err)
		return gone
	})
	eventuallyIn(t, 80*time.Second, "the file to be deleted", func() bool {
		time.Sleep(time.Second) // the job runs once a minute
		return refused(try(t, bob.Device, "GET", "/v1/media/"+u.FileID+"/download", nil), http.StatusGone, "gone")
	})
}

func TestUploadLimits(t *testing.T) {
	t.Parallel()
	alice := newPerson(t)
	start := func(kind string, size int64) error {
		return alice.DoWith(within(t, soon), app.Request{
			Method: "POST", Path: "/v1/media", Header: http.Header{"Idempotency-Key": {uuid.NewString()}},
			Body: map[string]any{"kind": kind, "size_bytes": size},
		}, nil)
	}
	for kind, limit := range map[string]int64{"photo": 16 << 20, "voice": 16 << 20, "video": 100 << 20, "document": 2 << 30, "avatar": 2 << 20} {
		check(t, start(kind, limit))
		wantRefused(t, kind+" over the limit", start(kind, limit+1), http.StatusBadRequest, "too_large")
	}
	// Storage takes only the size that was announced.
	u := startUpload(t, alice.Device, "photo", 1000)
	var answer struct {
		URLs []partURL `json:"urls"`
	}
	do(t, alice.Device, "POST", "/v1/media/"+u.FileID+"/parts", map[string]any{"parts": []int{1}}, &answer)
	if status, _, err := backend.Transfer(within(t, soon), "PUT", answer.URLs[0].URL, randomFile(2000)); err != nil || status < 400 {
		t.Errorf("storage took a larger file: status %d, %v", status, err)
	}
}

func TestProfilePhoto(t *testing.T) {
	t.Parallel()
	alice, bob := pair(t)
	photo := randomFile(5000)
	id := uploadFile(t, alice.Device, "avatar", photo)
	type profile struct {
		UserID      string  `json:"user_id"`
		DisplayName string  `json:"display_name"`
		About       string  `json:"about"`
		Avatar      *string `json:"avatar_file_id"`
	}
	do(t, alice.Device, "PATCH", "/v1/me", map[string]any{"display_name": "Alice", "about": "hi", "avatar_file_id": id}, nil)
	eventually(t, "her phone to learn about it", func() bool { return alice.Log().Account["profile"] > 0 })
	var answer struct {
		Profiles []profile `json:"profiles"`
	}
	do(t, bob.Device, "GET", "/v1/users?ids="+alice.UserID, nil, &answer)
	if len(answer.Profiles) != 1 || answer.Profiles[0].DisplayName != "Alice" || answer.Profiles[0].Avatar == nil || *answer.Profiles[0].Avatar != id {
		t.Fatal("Bob does not see the new profile")
	}
	if !bytes.Equal(downloadFile(t, bob.Device, id), photo) {
		t.Error("Bob sees another photo")
	}
	wantRefused(t, "the photo of someone else", try(t, bob.Device, "PATCH", "/v1/me", map[string]any{"avatar_file_id": id}), http.StatusBadRequest)
	do(t, alice.Device, "PATCH", "/v1/me", map[string]any{"avatar_file_id": nil}, nil)
	answer.Profiles = nil
	do(t, bob.Device, "GET", "/v1/users?ids="+alice.UserID, nil, &answer)
	if p := answer.Profiles[0]; p.Avatar != nil && *p.Avatar != "" {
		t.Error("the photo is still in the profile")
	}
}

type transferUpdate struct {
	TransferID string `json:"transfer_id"`
	State      string `json:"state"`
	Part       int    `json:"part"`
}

func TestHistoryTransferToWebsite(t *testing.T) {
	t.Parallel()
	alice, bob := pair(t)
	old := say(t, bob.Device, app.Direct(alice.UserID))
	arrives(t, alice.Device, old)
	web := link(t, alice)
	connect(t, web)

	var transfer struct {
		TransferID string `json:"transfer_id"`
		State      string `json:"state"`
	}
	do(t, alice.Device, "POST", "/v1/transfers", map[string]any{"to_device_id": web.ID}, &transfer)
	if transfer.State != "running" {
		t.Errorf("the transfer is %q", transfer.State)
	}
	path := "/v1/transfers/" + transfer.TransferID
	told := func(d *app.Device, state string, part int) {
		t.Helper()
		eventually(t, "the news that a transfer is "+state, func() bool {
			return slices.ContainsFunc(d.Events("transfer.update"), func(e app.Event) bool {
				return data[transferUpdate](t, e.Frame) == transferUpdate{transfer.TransferID, state, part}
			})
		})
	}
	parts := [][]byte{randomFile(70_000), randomFile(30_000)}
	for i, content := range parts {
		n := i + 1
		var address struct {
			URL string `json:"url"`
		}
		do(t, alice.Device, "POST", path+"/parts", map[string]any{"part": n, "size_bytes": len(content)}, &address)
		putFile(t, address.URL, content)
		do(t, alice.Device, "POST", fmt.Sprintf("%s/parts/%d/complete", path, n), nil, nil)
		told(web, "part_ready", n)
	}
	do(t, alice.Device, "POST", path+"/uploaded", map[string]any{"parts": len(parts)}, nil)
	wantRefused(t, "finishing too early", try(t, web, "POST", path+"/finish", map[string]any{"skipped": false}), http.StatusConflict, "not_finished")
	wantRefused(t, "someone else reads the transfer", try(t, bob.Device, "GET", path, nil), http.StatusNotFound, "not_found")
	for i, content := range parts {
		n := i + 1
		var address struct {
			URL string `json:"url"`
		}
		do(t, web, "GET", fmt.Sprintf("%s/parts/%d/download", path, n), nil, &address)
		status, got, err := backend.Transfer(within(t, slow), "GET", address.URL, nil)
		if err != nil || status != http.StatusOK || !bytes.Equal(got, content) {
			t.Errorf("part %d arrived wrong: status %d, %v", n, status, err)
		}
		do(t, web, "POST", fmt.Sprintf("%s/parts/%d/saved", path, n), nil, nil)
		told(alice.Device, "part_saved", n)
	}
	do(t, web, "POST", path+"/finish", map[string]any{"skipped": false}, nil)
	told(alice.Device, "finished", 0)
	do(t, web, "GET", "/v1/me", nil, nil) // both stay logged in
	do(t, alice.Device, "GET", "/v1/me", nil, nil)

	// The website asks for a file that is no longer there; the phone sends it.
	type request struct {
		RequestID string `json:"request_id"`
		FileID    string `json:"file_id"`
		MessageID string `json:"message_id"`
	}
	var asked request
	do(t, web, "POST", "/v1/media/requests", map[string]any{"file_id": uuid.NewString(), "message_id": old}, &asked)
	eventually(t, "the phone to be asked", func() bool {
		return slices.ContainsFunc(alice.Events("media.requested"), func(e app.Event) bool {
			r := data[request](t, e.Frame)
			return r.RequestID == asked.RequestID && r.MessageID == old
		})
	})
	again := uploadFile(t, alice.Device, "photo", parts[1])
	do(t, alice.Device, "POST", "/v1/media/requests/"+asked.RequestID+"/done", map[string]any{"file_id": again}, nil)
	eventually(t, "the website to get the file", func() bool {
		return slices.ContainsFunc(web.Events("media.ready"), func(e app.Event) bool { return data[request](t, e.Frame).FileID == again })
	})
	if !bytes.Equal(downloadFile(t, web, again), parts[1]) {
		t.Error("the website got another file")
	}
	alice.Close()
	eventually(t, "the phone to be offline", func() bool {
		return refused(try(t, web, "POST", "/v1/media/requests", map[string]any{"file_id": uuid.NewString(), "message_id": old}), http.StatusConflict, "phone_offline")
	})
}

// The old phone stays logged in until the chats are copied.
func TestHistoryTransferToNewPhone(t *testing.T) {
	t.Parallel()
	alice, bob := pair(t)
	old := alice.Device
	install := alice.install
	install.InstallID = uuid.NewString()
	login, err := install.LogIn(within(t, slow), alice.number, true)
	check(t, err)
	if !login.OldPhone {
		t.Error("the new phone does not learn that the old one is still there")
	}
	phone := login.Device
	watch(t, phone)
	connect(t, phone)
	id := say(t, bob.Device, app.Direct(alice.UserID))
	arrives(t, old, id)
	arrives(t, phone, id)

	var transfer struct {
		TransferID string     `json:"transfer_id"`
		QR         app.Secret `json:"qr"`
		State      string     `json:"state"`
	}
	do(t, phone, "POST", "/v1/transfers", map[string]any{}, &transfer)
	do(t, old, "POST", "/v1/transfers/claim", map[string]any{"qr": string(transfer.QR)}, nil)
	path := "/v1/transfers/" + transfer.TransferID
	do(t, old, "POST", path+"/uploaded", map[string]any{"parts": 0}, nil)
	do(t, phone, "POST", path+"/finish", map[string]any{"skipped": false}, nil)
	eventually(t, "the old phone to be logged out", func() bool { return old.Ended() != "" })
	alice.install, alice.Device = install, phone
	arrives(t, bob.Device, say(t, phone, app.Direct(bob.UserID)))
}
