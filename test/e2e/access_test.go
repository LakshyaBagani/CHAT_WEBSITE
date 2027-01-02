//go:build e2e

package e2e

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/google/uuid"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/e2e/app"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/e2e/stack"
)

func bearer(token app.Secret) http.Header {
	return http.Header{"Authorization": {"Bearer " + string(token)}}
}

// Eve has an account and knows every id, and gets nowhere.
func TestStrangerHasNoAccess(t *testing.T) {
	t.Parallel()
	alice, bob, eve := trio(t)
	toBob := app.Direct(bob.UserID)
	theirs := say(t, alice.Device, toBob)
	arrives(t, bob.Device, theirs)
	g := newGroup(t, alice, bob)
	inGroup := say(t, alice.Device, g.chat())
	arrives(t, bob.Device, inGroup)
	webOfAlice := link(t, alice)

	// Messages.
	for _, c := range []app.Content{
		{Edit: &app.Edit{TargetID: theirs, Text: "changed"}},
		{Delete: &app.Delete{TargetID: theirs}},
	} {
		wantReject(t, eve.Device, toBob, c, "not_allowed", "target_not_found")
		wantReject(t, eve.Device, app.Direct(alice.UserID), c, "not_allowed", "target_not_found")
		wantReject(t, eve.Device, g.chat(), c, "not_member")
	}
	wantReject(t, eve.Device, g.chat(), app.Say("let me in"), "not_member")
	m := arrives(t, bob.Device, inGroup)
	if _, err := eve.Request(within(t, soon), "chat.read", uuid.NewString(), map[string]any{"chat": g.chat(), "read": []app.ReadUpTo{{SenderID: alice.UserID, UpTo: m.Position()}}}); err == nil {
		t.Error("Eve can send ticks into a group")
	}
	if openChat(t, eve.Device, g.chat()).Allowed {
		t.Error("Eve can watch a group")
	}

	// Groups.
	hidden := []int{http.StatusForbidden, http.StatusNotFound}
	for _, r := range []struct {
		method, path string
		body         any
	}{
		{"GET", "", nil},
		{"GET", "/members", nil},
		{"PATCH", "", map[string]any{"name": "Eve's"}},
		{"PATCH", "/policies", map[string]any{"send_policy": "admins"}},
		{"POST", "/members", map[string]any{"user_ids": []string{eve.UserID}}},
		{"DELETE", "/members/" + bob.UserID, nil},
		{"PUT", "/members/" + eve.UserID + "/role", map[string]any{"role": "admin"}},
	} {
		if status, _ := app.Status(try(t, eve.Device, r.method, g.path(r.path), r.body)); !slices.Contains(hidden, status) {
			t.Errorf("Eve: %s group%s: status %d", r.method, r.path, status)
		}
	}
	var active struct{}
	if err := eve.Do(within(t, soon), "GET", "/v1/calls/active?group_id="+g.GroupID, nil, &active); err == nil {
		t.Error("Eve can ask about calls of a group")
	}

	// Files: only the owner can change an upload.
	u := startUpload(t, alice.Device, "photo", 1000)
	for _, r := range []struct {
		method, path string
		body         any
	}{{"GET", "/parts", nil}, {"POST", "/parts", map[string]any{"parts": []int{1}}}, {"POST", "/complete", nil}} {
		if status, _ := app.Status(try(t, eve.Device, r.method, "/v1/media/"+u.FileID+r.path, r.body)); !slices.Contains(hidden, status) {
			t.Errorf("Eve: %s upload%s: status %d", r.method, r.path, status)
		}
	}
	if status, _ := app.Status(try(t, eve.Device, "GET", "/v1/media/"+uuid.NewString()+"/download", nil)); status != http.StatusGone && status != http.StatusNotFound {
		t.Errorf("a file that does not exist: status %d", status)
	}

	// Devices.
	wantRefused(t, "Eve removes Alice's website", try(t, eve.Device, "DELETE", "/v1/devices/"+webOfAlice.ID, nil), http.StatusNotFound, "not_found")
	do(t, webOfAlice, "GET", "/v1/me", nil, nil)
	wantRefused(t, "Eve moves her chats to Alice's website", try(t, eve.Device, "POST", "/v1/transfers", map[string]any{"to_device_id": webOfAlice.ID}),
		http.StatusNotFound, "not_found")

	// What only a phone may do.
	for _, r := range []struct {
		method, path string
		body         any
	}{
		{"PUT", "/v1/push/token", map[string]any{"platform": "android", "token": "x"}},
		{"POST", "/v1/contacts/match", map[string]any{"phones": []string{}}},
		{"POST", "/v1/link/approve", map[string]any{"code": "ABCDEFGH"}},
		{"POST", "/v1/account/delete-code", nil},
	} {
		wantRefused(t, "a website: "+r.path, try(t, webOfAlice, r.method, r.path, r.body), http.StatusForbidden, "phone_only")
	}

	if m := arrives(t, bob.Device, theirs); m.Edited || m.Deleted {
		t.Error("Eve has changed a message")
	}
}

// Nobody can say who they are except with a token.
func TestForgedHeaders(t *testing.T) {
	t.Parallel()
	alice, eve := pair(t)
	forged := http.Header{"X-User-Id": {alice.UserID}, "X-Device-Id": {alice.ID}, "X-Device-Kind": {"phone"}}
	_, err := backend.Do(within(t, soon), app.Request{Method: "GET", Path: "/v1/me", Header: forged}, nil)
	wantRefused(t, "only headers", err, http.StatusUnauthorized)

	var me struct {
		UserID string `json:"user_id"`
	}
	check(t, eve.DoWith(within(t, soon), app.Request{Method: "GET", Path: "/v1/me", Header: forged}, &me))
	if me.UserID != eve.UserID {
		t.Error("headers have more weight than the token")
	}
	g := newGroup(t, alice, eve)
	removeMember(t, alice, g, eve)
	err = eve.DoWith(within(t, soon), app.Request{Method: "GET", Path: g.path(""), Header: forged}, nil)
	if err == nil {
		t.Error("Eve reads a group with Alice's id in a header")
	}
	for _, path := range []string{"/internal/livekit/webhook", "/.well-known/jwks.json", "/metrics", "/dev/otp"} {
		_, err := backend.Do(within(t, soon), app.Request{Method: "GET", Path: path}, nil)
		wantRefused(t, "the gateway passes on "+path, err, http.StatusNotFound)
	}
}

// signer signs tokens as the User service does. The local key is made by
// `make keys`; it is needed to make a token that is right but too old.
type signer struct {
	kid string
	key *ecdsa.PrivateKey
}

func localSigner(t *testing.T) signer {
	t.Helper()
	if !stack.Local() {
		t.Skip("needs the key that signs the tokens")
	}
	files, err := filepath.Glob("../../deploy/keys/*.pem")
	check(t, err)
	files = slices.DeleteFunc(files, func(f string) bool { return strings.HasSuffix(f, ".pub.pem") })
	if len(files) == 0 {
		t.Fatal("deploy/keys has no key; run make up")
	}
	newest := slices.Max(files)
	text, err := os.ReadFile(newest)
	check(t, err)
	block, _ := pem.Decode(text)
	if block == nil {
		t.Fatal("the key is not PEM")
	}
	key, err := x509.ParsePKCS8PrivateKey(block.Bytes)
	check(t, err)
	return signer{strings.TrimSuffix(filepath.Base(newest), ".pem"), key.(*ecdsa.PrivateKey)}
}

// token makes an access token for a device. change can make it wrong.
func (s signer) token(t *testing.T, d *app.Device, expires time.Time, change func(header, claims map[string]any)) app.Secret {
	t.Helper()
	header := map[string]any{"alg": "ES256", "typ": "JWT", "kid": s.kid}
	claims := map[string]any{
		"iss": "chat-user", "aud": "chat-api", "sub": d.UserID, "did": d.ID, "dk": d.Kind,
		"iat": expires.Add(-10 * time.Minute).Unix(), "exp": expires.Unix(), "jti": uuid.NewString(),
	}
	if change != nil {
		change(header, claims)
	}
	encode := func(v any) string {
		body, err := json.Marshal(v)
		check(t, err)
		return base64.RawURLEncoding.EncodeToString(body)
	}
	text := encode(header) + "." + encode(claims)
	if header["alg"] == "none" {
		return app.Secret(text + ".")
	}
	sum := sha256.Sum256([]byte(text))
	r, v, err := ecdsa.Sign(rand.Reader, s.key, sum[:])
	check(t, err)
	signature := make([]byte, 64)
	r.FillBytes(signature[:32])
	v.FillBytes(signature[32:])
	return app.Secret(text + "." + base64.RawURLEncoding.EncodeToString(signature))
}

func TestExpiredAndWrongTokens(t *testing.T) {
	t.Parallel()
	alice := newPerson(t)
	good := localSigner(t)
	otherKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	check(t, err)
	later := time.Now().Add(5 * time.Minute)
	set := func(claim string, value any) func(_, claims map[string]any) {
		return func(_, claims map[string]any) { claims[claim] = value }
	}
	mine := string(alice.AccessToken())
	tests := map[string]struct {
		token app.Secret
		want  int // 0: accepted
	}{
		"right":             {good.token(t, alice.Device, later, nil), 0}, // so the others fail for their own reason
		"expired":           {good.token(t, alice.Device, time.Now().Add(-time.Minute), nil), http.StatusUnauthorized},
		"signed by another": {signer{good.kid, otherKey}.token(t, alice.Device, later, nil), http.StatusUnauthorized},
		"not signed":        {good.token(t, alice.Device, later, func(h, _ map[string]any) { h["alg"] = "none" }), http.StatusUnauthorized},
		"other issuer":      {good.token(t, alice.Device, later, set("iss", "someone")), http.StatusUnauthorized},
		"other audience":    {good.token(t, alice.Device, later, set("aud", "someone")), http.StatusForbidden},
		"changed":           {app.Secret(mine[:len(mine)-10] + "AAAAAAAAAA"), http.StatusUnauthorized},
		"no token":          {"", http.StatusUnauthorized},
		"refresh token":     {alice.RefreshToken(), http.StatusUnauthorized},
	}
	for name, test := range tests {
		_, err := backend.Do(within(t, soon), app.Request{Method: "GET", Path: "/v1/me", Header: bearer(test.token)}, nil)
		if status, _ := app.Status(err); status != test.want || (test.want == 0 && err != nil) {
			t.Errorf("%s: %v, want status %d", name, err, test.want)
		}
		socket, resp, err := websocket.Dial(within(t, soon), "ws"+stack.Gateway[4:]+"/v1/ws", &websocket.DialOptions{HTTPHeader: bearer(test.token)})
		if err == nil {
			_ = socket.CloseNow()
		}
		if (err == nil) != (test.want == 0) || resp != nil && err != nil && resp.StatusCode != test.want {
			t.Errorf("%s: the socket opens: %v", name, err == nil)
		}
	}

	// The browser of someone who is logged in sends the cookie also for a page
	// of another site, which must not get a connection.
	web := link(t, alice)
	for origin, want := range map[string]bool{stack.Origin: true, "https://evil.example": false, "": false} {
		header := http.Header{"Cookie": {"chat_at=" + string(web.AccessToken())}}
		if origin != "" {
			header.Set("Origin", origin)
		}
		socket, _, err := websocket.Dial(within(t, soon), "ws"+stack.Gateway[4:]+"/v1/ws", &websocket.DialOptions{HTTPHeader: header})
		if err == nil {
			_ = socket.CloseNow()
		}
		if (err == nil) != want {
			t.Errorf("a page from %q opens the socket: %v, want %v", origin, err == nil, want)
		}
	}
}

// A connection does not live longer than its token.
func TestConnectionEndsWithItsToken(t *testing.T) {
	alice := newPerson(t) // before the others, because this test takes long
	t.Parallel()
	token := localSigner(t).token(t, alice.Device, time.Now().Add(5*time.Second), nil)
	ctx := within(t, time.Minute)
	socket, _, err := websocket.Dial(ctx, "ws"+stack.Gateway[4:]+"/v1/ws", &websocket.DialOptions{HTTPHeader: bearer(token)})
	check(t, err)
	defer func() { _ = socket.CloseNow() }()
	check(t, socket.Write(ctx, websocket.MessageText, []byte(`{"type":"hello","id":"1","data":{"saved_seq":0,"app_open":false}}`)))
	for {
		if _, _, err = socket.Read(ctx); err != nil {
			break
		}
	}
	if code := websocket.CloseStatus(err); code != 4401 {
		t.Errorf("the connection ended with %d, want 4401", code)
	}
}

func TestLoginCodes(t *testing.T) {
	t.Parallel()
	alice := newPerson(t)
	ctx := within(t, slow)
	// The code works only for the install that asked for it, also after a wrong
	// try.
	challenge, err := alice.install.Ask(ctx, alice.number)
	check(t, err)
	code, err := stack.Code(ctx, alice.number)
	check(t, err)
	thief := app.Install{Client: backend, Codes: stack.Code, InstallID: uuid.NewString()}
	if _, err := thief.Verify(ctx, challenge, code, false); err == nil {
		t.Error("the code works on another device")
	}
	wrong := app.Secret("000000")
	if code == wrong {
		wrong = "000001"
	}
	if _, err = alice.install.Verify(ctx, challenge, wrong, false); !refused(err, http.StatusBadRequest, "wrong_code") {
		t.Errorf("a wrong code: %v", err)
	}
	one, err := alice.install.Verify(ctx, challenge, code, false)
	check(t, err)
	watch(t, one.Device)
	if one.NewUser || one.Device.UserID != alice.UserID {
		t.Error("the second login made another account")
	}
	alice.Device = one.Device
}

// A refresh token that was replaced long ago was copied: the device is removed.
// Within a minute it gives the same new token, because an answer can get lost.
func TestRepeatedRefresh(t *testing.T) {
	t.Parallel()
	alice := newPerson(t)
	body := map[string]any{"refresh_token": string(alice.RefreshToken())}
	var one, two struct {
		RefreshToken app.Secret `json:"refresh_token"`
	}
	_, err := backend.Do(within(t, slow), app.Request{Method: "POST", Path: "/v1/auth/refresh", Body: body}, &one)
	check(t, err)
	_, err = backend.Do(within(t, slow), app.Request{Method: "POST", Path: "/v1/auth/refresh", Body: body}, &two)
	check(t, err)
	if one.RefreshToken == "" || one.RefreshToken != two.RefreshToken {
		t.Error("two answers to one refresh token are not the same")
	}
	check(t, alice.Refresh(within(t, slow))) // still its first token
	check(t, alice.Refresh(within(t, slow)))
	_, err = backend.Do(within(t, slow), app.Request{Method: "POST", Path: "/v1/auth/refresh", Body: body}, nil)
	wantRefused(t, "a token from two refreshes ago", err, http.StatusUnauthorized, "session_ended")
	wantRefused(t, "the device after that", alice.Refresh(within(t, slow)), http.StatusUnauthorized, "session_ended")
}
