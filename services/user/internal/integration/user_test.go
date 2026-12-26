//go:build integration

package integration

import (
	"context"
	"fmt"
	"math"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/login"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/user"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
)

func TestUser(t *testing.T) {
	s := startServers(t)
	for name, test := range map[string]func(*testing.T, *env){
		"login, refresh, logout":          testLoginRefreshLogout,
		"three codes an hour":             testCodesPerHour,
		"a failed SMS counts":             testFailedSMS,
		"a code lives 5 minutes":          testCodeLife,
		"waits after wrong codes":         testWaits,
		"a code belongs to one install":   testOtherInstall,
		"a new code ends the old one":     testNewCodeEndsOld,
		"two right checks at once":        testTwoChecks,
		"two sign-ups at once":            testTwoSignUps,
		"login resumes":                   testLoginResumes,
		"new phone replaces the old":      testReplacePhone,
		"new phone copies first":          testKeepOldPhone,
		"copying from a phone that left":  testOldPhoneLeaves,
		"refresh tokens":                  testRefresh,
		"refresh at once":                 testRefreshAtOnce,
		"website sessions":                testWebsiteSession,
		"link a website":                  testLink,
		"at most three websites":          testThreeWebsites,
		"linking resumes":                 testLinkResumes,
		"provider codes":                  testProviderCodes,
		"provider limits":                 testProviderLimits,
		"demo numbers":                    testDemoNumbers,
		"wrong link codes":                testWrongLinkCodes,
		"identity headers":                testIdentity,
		"remove devices":                  testRemoveDevices,
		"unused devices":                  testUnusedDevices,
		"blocks reach Redis first":        testBlocks,
		"block lists are corrected":       testCompare,
		"profiles":                        testProfiles,
		"contacts":                        testContacts,
		"delete the account":              testDeleteAccount,
		"delete code of another account":  testDeleteOtherAccount,
		"internal API":                    testRPC,
		"events reach Kafka in order":     testRelay,
		"transfer closed":                 testTransferClosed,
		"bad requests":                    testBadRequests,
		"old rows are deleted":            testCleanup,
		"a standby must have the block":   testStandby,
		"a late reload after data loss":   testLateReload,
		"a guess counts after hanging up": testHangUp,
		"only one server does a job":      testLock,
		"kept changes and undone ones":    testTransactions,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			test(t, s.newEnv(t))
		})
	}
}

func testLoginRefreshLogout(t *testing.T, e *env) {
	c := e.newPhone()
	first := c.login(t, false)
	same(t, "new_user", first.Body["new_user"], any(true))
	same(t, "old_phone", first.Body["old_phone"], any(false))
	same(t, "acl in Redis", e.raw.HGet(t.Context(), "acl:user:"+c.user, "_s").Val(), "active")
	same(t, "phone of /v1/me", c.send("GET", "/v1/me", nil).want(t, 200, "").text("phone"), c.phone)

	second := c.refreshWith(c.refresh).want(t, 200, "")
	if second.text("refresh_token") == c.refresh {
		t.Error("refresh gave the old token")
	}
	c.refresh = second.text("refresh_token")

	c.send("POST", "/v1/auth/logout", nil).want(t, 204, "")
	c.send("GET", "/v1/me", nil).want(t, 401, "unauthenticated")
	ended := c.refreshWith(c.refresh).want(t, 401, "session_ended")
	same(t, "reason", ended.errorField("reason"), any("logged_out"))
	same(t, "events", strings.Join(describe(e.events(t)), ", "), "linked "+c.device+", logged_out "+c.device)

	previous := c.device
	again := c.login(t, false)
	same(t, "new_user", again.Body["new_user"], any(false))
	same(t, "inherits from", e.chat.last().inherit.String(), previous)
	same(t, "events", strings.Join(describe(e.events(t)), ", "), "removed "+previous+" replaced_by_new_phone, linked "+c.device)
}

func testCodesPerHour(t *testing.T, e *env) {
	c := e.newPhone()
	for range 3 {
		c.askCode().want(t, 202, "")
		c.install = uuid.NewString() // the limit is about the number
		e.clock.Advance(time.Minute)
	}
	refused := c.askCode().want(t, 429, "otp_limit")
	same(t, "retry_after_ms", refused.errorField("retry_after_ms"), any(float64((57 * time.Minute).Milliseconds())))
	same(t, "Retry-After", refused.Header.Get("Retry-After"), "3420")
	e.newPhone().askCode().want(t, 202, "") // another number
	e.clock.Advance(57*time.Minute - time.Second)
	c.askCode().want(t, 429, "otp_limit")
	e.clock.Advance(time.Second)
	c.askCode().want(t, 202, "")
	c.askCode().want(t, 429, "otp_limit")

	// Many at once cannot pass the limit.
	many := e.newPhone()
	var wg sync.WaitGroup
	statuses := make([]int, 8)
	for i := range statuses {
		wg.Go(func() { statuses[i] = many.again().askCode().Status })
	}
	wg.Wait()
	accepted := 0
	for _, status := range statuses {
		if status == 202 {
			accepted++
		}
	}
	same(t, "accepted at once", accepted, 3)
}

func testFailedSMS(t *testing.T, e *env) {
	c := e.newPhone()
	e.sms.setDown(true)
	for range 3 {
		c.askCode().want(t, 503, "unavailable")
	}
	e.sms.setDown(false)
	c.askCode().want(t, 429, "otp_limit")
}

func testCodeLife(t *testing.T, e *env) {
	c := e.newPhone()
	challenge := c.askCode().want(t, 202, "").text("challenge_id")
	e.clock.Advance(5 * time.Minute)
	c.verify(challenge, e.sms.code(c.phone), false).want(t, 200, "")

	d := e.newPhone()
	challenge = d.askCode().want(t, 202, "").text("challenge_id")
	e.clock.Advance(5*time.Minute + time.Second)
	d.verify(challenge, e.sms.code(d.phone), false).want(t, 410, "expired")
}

func wrong(code string) string {
	if code == "000000" {
		return "000001"
	}
	return "000000"
}

func testWaits(t *testing.T, e *env) {
	c := e.newPhone()
	fail := func(wait time.Duration) {
		t.Helper()
		challenge := c.askCode().want(t, 202, "").text("challenge_id")
		bad := wrong(e.sms.code(c.phone))
		same(t, "tries_left", c.verify(challenge, bad, false).want(t, 400, "wrong_code").errorField("tries_left"), any(2.0))
		same(t, "tries_left", c.verify(challenge, bad, false).want(t, 400, "wrong_code").errorField("tries_left"), any(1.0))
		third := c.verify(challenge, bad, false).want(t, 429, "wait")
		same(t, "wait", third.errorField("retry_after_ms"), any(float64(wait.Milliseconds())))
		// The right code is too late, now and after the wait.
		c.verify(challenge, e.sms.code(c.phone), false).want(t, 429, "wait")
		c.askCode().want(t, 429, "wait")
		e.clock.Advance(wait - time.Second)
		c.askCode().want(t, 429, "wait")
		e.clock.Advance(time.Second)
		c.verify(challenge, e.sms.code(c.phone), false).want(t, 410, "expired")
	}
	fail(5 * time.Minute)
	c.again().login(t, false) // the owner, on another device, need not wait
	fail(time.Hour)
	fail(12 * time.Hour)
	fail(24 * time.Hour)
	fail(24 * time.Hour)
	c.login(t, false) // a right code resets the count
	e.clock.Advance(time.Hour)
	fail(5 * time.Minute)
}

func testOtherInstall(t *testing.T, e *env) {
	c := e.newPhone()
	challenge := c.askCode().want(t, 202, "").text("challenge_id")
	code := e.sms.code(c.phone)
	c.again().verify(challenge, code, false).want(t, 410, "expired")
	c.verify(challenge, code, false).want(t, 200, "")
	c.again().verify(challenge, code, false).want(t, 410, "expired")
}

func testHangUp(t *testing.T, e *env) {
	c := e.newPhone()
	challenge := c.askCode().want(t, 202, "").text("challenge_id")
	gone, hangUp := context.WithCancel(t.Context())
	hangUp()
	_, err := e.logins.Verify(gone, login.VerifyInput{Attempt: login.Attempt{
		Challenge: mustID[user.ChallengeID](t, challenge), Install: mustID[user.InstallID](t, c.install),
		Code: logging.NewSecret(wrong(e.sms.code(c.phone))),
	}, DeviceName: "Test phone"})
	if err == nil {
		t.Fatal("a wrong code was accepted")
	}
	same(t, "wrong tries", query[int](t, e, `SELECT wrong_tries FROM otp_challenges`), 1)
}

func testNewCodeEndsOld(t *testing.T, e *env) {
	c := e.newPhone()
	old := c.askCode().want(t, 202, "").text("challenge_id")
	oldCode := e.sms.code(c.phone)
	c.askCode().want(t, 202, "")
	c.verify(old, oldCode, false).want(t, 410, "expired")
}

func testTwoChecks(t *testing.T, e *env) {
	c := e.newPhone()
	challenge := c.askCode().want(t, 202, "").text("challenge_id")
	code := e.sms.code(c.phone)
	replies := make([]reply, 4)
	var wg sync.WaitGroup
	for i := range replies {
		wg.Go(func() { replies[i] = c.verify(challenge, code, false) })
	}
	wg.Wait()
	for _, r := range replies {
		r.want(t, 200, "")
		same(t, "device_id", r.text("device_id"), replies[0].text("device_id"))
		same(t, "new_user", r.Body["new_user"], any(true))
		if r.text("refresh_token") != replies[0].text("refresh_token") {
			t.Error("two answers with different refresh tokens: one of them would be dead")
		}
	}
	same(t, "devices", query[int](t, e, `SELECT count(*) FROM devices`), 1)
}

func testTwoSignUps(t *testing.T, e *env) {
	a := e.newPhone()
	b := a.again()
	challengeA := a.askCode().want(t, 202, "").text("challenge_id")
	codeA := e.sms.code(a.phone)
	challengeB := b.askCode().want(t, 202, "").text("challenge_id")
	codeB := e.sms.code(a.phone)
	var replyA, replyB reply
	var wg sync.WaitGroup
	wg.Go(func() { replyA = a.verify(challengeA, codeA, false) })
	wg.Go(func() { replyB = b.verify(challengeB, codeB, false) })
	wg.Wait()
	replyA.want(t, 200, "")
	replyB.want(t, 200, "")
	same(t, "user_id", replyA.text("user_id"), replyB.text("user_id"))
	same(t, "accounts", query[int](t, e, `SELECT count(*) FROM users`), 1)
	same(t, "active phones", query[int](t, e, `SELECT count(*) FROM devices WHERE state = 'active'`), 1)
}

func testLoginResumes(t *testing.T, e *env) {
	c := e.newPhone()
	challenge := c.askCode().want(t, 202, "").text("challenge_id")
	code := e.sms.code(c.phone)

	e.chat.set(true, nil)
	c.verify(challenge, code, false).want(t, 503, "unavailable")
	same(t, "state", query[string](t, e, `SELECT state FROM devices`), "pending")
	c.user, c.device = query[string](t, e, `SELECT user_id::text FROM devices`), query[string](t, e, `SELECT id::text FROM devices`)
	c.send("GET", "/v1/me", nil).want(t, 401, "unauthenticated") // pending is not logged in

	// The server stops right after Chat has the device.
	ctx, stop := context.WithCancel(t.Context())
	e.chat.set(false, stop)
	_, err := e.logins.Verify(ctx, login.VerifyInput{Attempt: login.Attempt{
		Challenge: mustID[user.ChallengeID](t, challenge), Install: mustID[user.InstallID](t, c.install), Code: logging.NewSecret(code),
	}, DeviceName: "Test phone"})
	if err == nil {
		t.Fatal("a login that was stopped succeeded")
	}
	same(t, "state", query[string](t, e, `SELECT state FROM devices`), "pending")

	e.chat.set(false, nil)
	done := c.verify(challenge, code, false).want(t, 200, "")
	same(t, "device", done.text("device_id"), c.device)
	same(t, "new_user", done.Body["new_user"], any(true))
	same(t, "events", strings.Join(describe(e.events(t)), ", "), "linked "+c.device)
}

func testReplacePhone(t *testing.T, e *env) {
	old := e.newUser(t)
	web := old.linkWebsite(t)
	e.events(t)
	next := old.again()
	next.login(t, false)
	same(t, "user", next.user, old.user)
	same(t, "inherits from", e.chat.last().inherit.String(), old.device)
	same(t, "events", strings.Join(describe(e.events(t)), ", "), "removed "+old.device+" replaced_by_new_phone, linked "+next.device)
	old.send("GET", "/v1/me", nil).want(t, 401, "unauthenticated")
	same(t, "reason", old.refreshWith(old.refresh).want(t, 401, "session_ended").errorField("reason"), any("removed"))
	web.send("GET", "/v1/me", nil).want(t, 200, "") // websites stay
}

func testKeepOldPhone(t *testing.T, e *env) {
	old := e.newUser(t)
	next := old.again()
	r := next.login(t, true)
	same(t, "old_phone", r.Body["old_phone"], any(true))
	old.send("GET", "/v1/me", nil).want(t, 200, "")
	same(t, "old_phone after refresh", next.refreshWith(next.refresh).want(t, 200, "").Body["old_phone"], any(true))

	// Only one phone can be coming in: a second try replaces the first.
	other := old.again()
	other.login(t, true)
	next.send("GET", "/v1/me", nil).want(t, 401, "unauthenticated")
	old.send("GET", "/v1/me", nil).want(t, 200, "")
	e.events(t)

	arrive := func(c *client) {
		t.Helper()
		if err := e.logins.Arrive(t.Context(), mustID[user.ID](t, c.user), mustID[user.DeviceID](t, c.device)); err != nil {
			t.Fatal(err)
		}
	}
	arrive(next) // removed: nothing happens
	same(t, "events", len(e.events(t)), 0)
	arrive(other)
	arrive(other) // again: nothing more
	same(t, "events", strings.Join(describe(e.events(t)), ", "), "removed "+old.device+" replaced_by_new_phone")
	old.send("GET", "/v1/me", nil).want(t, 401, "unauthenticated")
	r = other.refreshWith(other.refresh).want(t, 200, "")
	same(t, "old_phone", r.Body["old_phone"], any(false))
}

func testOldPhoneLeaves(t *testing.T, e *env) {
	old := e.newUser(t)
	second := old.again()
	second.login(t, true)
	old.send("POST", "/v1/auth/logout", nil).want(t, 204, "")
	same(t, "old_phone", second.refreshWith(second.refresh).want(t, 200, "").Body["old_phone"], any(false))
	// Now the second is the old phone, from which a third can copy.
	third := old.again()
	same(t, "old_phone", third.login(t, true).Body["old_phone"], any(true))
	same(t, "inherits from", e.chat.last().inherit.String(), second.device)
	second.send("GET", "/v1/me", nil).want(t, 200, "")
}

func testRefresh(t *testing.T, e *env) {
	c := e.newUser(t)
	first := c.refresh
	second := c.refreshWith(first).want(t, 200, "").text("refresh_token")
	e.clock.Advance(59 * time.Second)
	if got := c.refreshWith(first).want(t, 200, "").text("refresh_token"); got != second {
		t.Error("a repeat within 60 seconds did not get the same token")
	}
	third := c.refreshWith(second).want(t, 200, "").text("refresh_token")

	// Nothing that was made up works, and it does no harm.
	parts := strings.Split(third, ".")
	for _, forged := range []string{
		"", "x", "a.b.c", parts[0] + ".9." + parts[2], parts[0] + "." + parts[1] + ".AAAA",
		parts[0] + ".1." + parts[2], parts[0] + "." + parts[1] + ".",
	} {
		r := c.refreshWith(forged)
		if r.Status != 401 {
			t.Errorf("a forged token got %v", r)
		}
	}
	c.send("GET", "/v1/me", nil).want(t, 200, "")
	e.events(t)

	// The token before the last, too late: it was copied.
	e.clock.Advance(time.Minute)
	reused := c.refreshWith(second).want(t, 401, "session_ended")
	same(t, "reason", reused.errorField("reason"), any("removed"))
	same(t, "events", strings.Join(describe(e.events(t)), ", "), "removed "+c.device+" token_reused")
	c.refreshWith(third).want(t, 401, "session_ended")
	c.send("GET", "/v1/me", nil).want(t, 401, "unauthenticated")

	// Two generations old is a copy even within 60 seconds.
	d := e.newUser(t)
	one := d.refresh
	two := d.refreshWith(one).text("refresh_token")
	d.refreshWith(two).want(t, 200, "")
	d.refreshWith(one).want(t, 401, "session_ended")
	d.send("GET", "/v1/me", nil).want(t, 401, "unauthenticated")

	unknown := uuid.NewString() + "." + parts[1] + "." + parts[2]
	same(t, "reason", c.refreshWith(unknown).want(t, 401, "session_ended").errorField("reason"), any("account_deleted"))
}

func testRefreshAtOnce(t *testing.T, e *env) {
	c := e.newUser(t)
	tokens := make([]string, 6)
	var wg sync.WaitGroup
	for i := range tokens {
		wg.Go(func() { tokens[i] = c.refreshWith(c.refresh).text("refresh_token") })
	}
	wg.Wait()
	if tokens[0] == "" || len(slices.Compact(tokens)) != 1 {
		t.Error("refreshes at once did not all get the same token")
	}
	c.refreshWith(tokens[0]).want(t, 200, "")
}

func testWebsiteSession(t *testing.T, e *env) {
	c := e.newUser(t)
	w := c.linkWebsite(t)
	r := w.refreshWith(w.refresh).want(t, 200, "")
	if _, shown := r.Body["refresh_token"]; shown {
		t.Error("the website sees the refresh token")
	}
	for name, path := range map[string]string{"chat_at": "/", "chat_rt": "/v1/auth/refresh"} {
		cookie := r.Cookies[name]
		if cookie == nil || !cookie.HttpOnly || !cookie.Secure || cookie.SameSite != http.SameSiteStrictMode || cookie.Path != path {
			t.Errorf("cookie %s is not protected", name)
		}
	}
	token := r.Cookies["chat_rt"].Value
	// In a body it would come back in a body, where scripts can read it.
	c.refreshWith(token).want(t, 401, "session_ended")

	e.clock.Advance(login.WebLife - time.Second)
	token = w.refreshWith(token).want(t, 200, "").Cookies["chat_rt"].Value // 7 more days
	e.clock.Advance(login.WebLife)
	ended := w.refreshWith(token).want(t, 401, "session_ended")
	same(t, "reason", ended.errorField("reason"), any("expired"))
	if cookie := ended.Cookies["chat_rt"]; cookie == nil || cookie.MaxAge >= 0 {
		t.Error("the dead cookie stays")
	}

	other := c.linkWebsite(t)
	e.events(t)
	other.send("POST", "/v1/auth/logout", nil).want(t, 204, "")
	same(t, "events", strings.Join(describe(e.events(t)), ", "), "removed "+other.device+" logout")
}

func testLink(t *testing.T, e *env) {
	c := e.newUser(t)
	w := e.newWebsite(t)
	if strings.Contains(w.qr, w.secret) {
		t.Fatal("the QR code has the secret in it")
	}
	same(t, "state", w.poll().want(t, 200, "").text("state"), "waiting")
	e.events(t)
	approved := c.send("POST", "/v1/link/approve", dict{"qr": w.qr}).want(t, 200, "")

	thief := *w
	thief.secret = "guess"
	thief.poll().want(t, 404, "not_found")
	thief.secret = ""
	thief.poll().want(t, 404, "not_found")

	r := w.poll().want(t, 200, "")
	same(t, "state", r.text("state"), "approved")
	same(t, "user", w.user, c.user)
	same(t, "device", w.device, approved.text("device_id"))
	same(t, "events", strings.Join(describe(e.events(t)), ", "), "linked "+w.device)
	first := w.refresh
	w.poll().want(t, 200, "") // the first answer got lost
	if w.refresh != first {
		t.Error("asking again made another token")
	}
	w.send("GET", "/v1/me", nil).want(t, 200, "")

	// The same user can repeat it; somebody else cannot take it over.
	same(t, "device", c.approve(w).want(t, 200, "").text("device_id"), w.device)
	e.newUser(t).approve(w).want(t, 404, "code_expired")
	w.approve(e.newWebsite(t)).want(t, 403, "phone_only")

	// Two users at once: one of them wins.
	contested := e.newWebsite(t)
	a, b := e.newUser(t), e.newUser(t)
	var replies [2]reply
	var wg sync.WaitGroup
	wg.Go(func() { replies[0] = a.approve(contested) })
	wg.Go(func() { replies[1] = b.approve(contested) })
	wg.Wait()
	same(t, "sum of the statuses", replies[0].Status+replies[1].Status, 200+404)

	late := e.newWebsite(t)
	e.raw.Del(t.Context(), "link:"+late.link) // as after 3 minutes
	c.approve(late).want(t, 404, "code_expired")
	late.poll().want(t, 404, "not_found")
	if ttl := e.raw.PTTL(t.Context(), "link:"+contested.link).Val(); ttl <= 0 || ttl > 3*time.Minute {
		t.Errorf("link session lives %v, want up to 3 minutes", ttl)
	}
}

func testThreeWebsites(t *testing.T, e *env) {
	c := e.newUser(t)
	c.linkWebsite(t)
	c.linkWebsite(t)
	replies := make([]reply, 3)
	websites := make([]*website, len(replies))
	for i := range websites {
		websites[i] = e.newWebsite(t)
	}
	var wg sync.WaitGroup
	for i := range replies {
		wg.Go(func() { replies[i] = c.approve(websites[i]) })
	}
	wg.Wait()
	linked := 0
	for _, r := range replies {
		if r.Status == 200 {
			linked++
		} else {
			r.want(t, 409, "too_many_devices")
		}
	}
	same(t, "linked at once beside two", linked, 1)
	same(t, "active", query[int](t, e, `SELECT count(*) FROM devices WHERE kind = 'web' AND state = 'active'`), 3)
	same(t, "pending", query[int](t, e, `SELECT count(*) FROM devices WHERE state = 'pending'`), 0)
	c.approve(e.newWebsite(t)).want(t, 409, "too_many_devices")
}

func testLinkResumes(t *testing.T, e *env) {
	c := e.newUser(t)
	w := e.newWebsite(t)
	e.events(t)
	e.chat.set(true, nil)
	c.approve(w).want(t, 503, "unavailable")
	same(t, "state", w.poll().text("state"), "waiting")
	e.chat.set(false, nil)
	e.redis.down.Store(true)
	c.approve(w).want(t, 503, "unavailable") // active, but the website does not know
	same(t, "state", w.poll().text("state"), "waiting")
	e.redis.down.Store(false)
	c.approve(w).want(t, 200, "")
	same(t, "state", w.poll().text("state"), "approved")
	same(t, "events", strings.Join(describe(e.events(t)), ", "), "linked "+w.device)
	same(t, "websites", query[int](t, e, `SELECT count(*) FROM devices WHERE kind = 'web'`), 1)
}

func testWrongLinkCodes(t *testing.T, e *env) {
	c := e.newUser(t)
	w := e.newWebsite(t)
	try := func(body dict) reply { return c.send("POST", "/v1/link/approve", body) }
	for range 5 {
		try(dict{"code": "AAAAAAAA"}).want(t, 404, "code_expired")
	}
	try(dict{"code": strings.ToLower(w.code)}).want(t, 200, "") // right codes do not count
	try(dict{"qr": w.link + ".AAAAAAAA"}).want(t, 404, "code_expired")
	refused := try(dict{"code": w.code}).want(t, 429, "rate_limited")
	if ms, _ := refused.errorField("retry_after_ms").(float64); ms <= 0 || ms > float64((10*time.Minute).Milliseconds()) {
		t.Errorf("retry_after_ms = %v", ms)
	}
	e.newUser(t).approve(e.newWebsite(t)).want(t, 200, "") // somebody else is not affected
}

func testIdentity(t *testing.T, e *env) {
	c, other := e.newUser(t), e.newUser(t)
	w := c.linkWebsite(t)
	good := c.header()
	e.send("GET", "/v1/me", good, nil).want(t, 200, "")
	change := func(name string, values ...string) http.Header {
		h := good.Clone()
		h[name] = values
		return h
	}
	for name, header := range map[string]http.Header{
		"none":                  {},
		"no user":               change("X-User-Id"),
		"no device":             change("X-Device-Id"),
		"no kind":               change("X-Device-Kind"),
		"another user":          change("X-User-Id", other.user),
		"another user's device": change("X-Device-Id", other.device),
		"two users":             change("X-User-Id", c.user, other.user),
		"list of users":         change("X-User-Id", c.user+","+other.user),
		"unknown kind":          change("X-Device-Kind", "admin"),
		"website as phone":      {"X-User-Id": {w.user}, "X-Device-Id": {w.device}, "X-Device-Kind": {"phone"}},
		"unknown device":        change("X-Device-Id", uuid.NewString()),
		"not an id":             change("X-User-Id", "' OR 1=1 --"),
	} {
		for _, request := range []string{"GET /v1/me", "DELETE /v1/account", "PUT /v1/blocks/" + other.user, "POST /v1/link/approve"} {
			method, path, _ := strings.Cut(request, " ")
			if r := e.send(method, path, header, nil); r.Status != 401 {
				t.Errorf("%s, %s: got %v, want 401", name, request, r)
			}
		}
	}
	for _, request := range []string{"POST /v1/account/delete-code", "DELETE /v1/account", "POST /v1/contacts/match", "POST /v1/link/approve"} {
		method, path, _ := strings.Cut(request, " ")
		w.send(method, path, nil).want(t, 403, "phone_only")
	}
}

func testRemoveDevices(t *testing.T, e *env) {
	c, other := e.newUser(t), e.newUser(t)
	a, b := c.linkWebsite(t), c.linkWebsite(t)
	list := c.send("GET", "/v1/devices", nil).want(t, 200, "").Body["devices"].([]any)
	same(t, "devices", len(list), 3)
	same(t, "current", list[0].(dict)["current"], any(true))
	same(t, "name", list[1].(dict)["name"], any("Browser"))
	e.events(t)

	a.send("DELETE", "/v1/devices/"+b.device, nil).want(t, 403, "forbidden")
	a.send("DELETE", "/v1/devices/"+c.device, nil).want(t, 403, "forbidden")
	other.send("DELETE", "/v1/devices/"+a.device, nil).want(t, 404, "not_found")
	same(t, "events", len(e.events(t)), 0)

	c.send("DELETE", "/v1/devices/"+a.device, nil).want(t, 204, "")
	c.send("DELETE", "/v1/devices/"+a.device, nil).want(t, 204, "")
	b.send("DELETE", "/v1/devices/"+b.device, nil).want(t, 204, "")
	same(t, "events", strings.Join(describe(e.events(t)), ", "), "removed "+a.device+" removed_by_phone, removed "+b.device+" logout")
	a.send("GET", "/v1/me", nil).want(t, 401, "unauthenticated")
	same(t, "reason", a.refreshWith(a.refresh).want(t, 401, "session_ended").errorField("reason"), any("removed"))
}

func testUnusedDevices(t *testing.T, e *env) {
	run := func(job func(context.Context) error) string {
		t.Helper()
		if err := job(t.Context()); err != nil {
			t.Fatal(err)
		}
		return strings.Join(describe(e.events(t)), ", ")
	}
	c := e.newUser(t)
	used := c.linkWebsite(t)
	unopened := e.newWebsite(t)
	unopenedID := c.approve(unopened).want(t, 200, "").text("device_id")
	stuck := e.newPhone()
	e.chat.set(true, nil)
	challenge := stuck.askCode().text("challenge_id")
	stuck.verify(challenge, e.sms.code(stuck.phone), false).want(t, 503, "unavailable")
	e.chat.set(false, nil)
	stuckID := query[string](t, e, `SELECT id::text FROM devices WHERE state = 'pending'`)
	e.events(t)

	e.clock.Advance(10*time.Minute - time.Second)
	same(t, "too early", run(e.devices.RemoveNeverUsed), "")
	e.clock.Advance(time.Second)
	removed := run(e.devices.RemoveNeverUsed)
	for _, id := range []string{unopenedID, stuckID} {
		if !strings.Contains(removed, "removed "+id+" never_activated") {
			t.Errorf("device %s was not removed: %s", id, removed)
		}
	}
	same(t, "again", run(e.devices.RemoveNeverUsed), "")

	e.clock.Advance(login.WebLife - 11*time.Minute)
	same(t, "website used 6 days ago", run(e.devices.RemoveUnused), "")
	used.refresh = used.refreshWith(used.refresh).want(t, 200, "").Cookies["chat_rt"].Value
	e.clock.Advance(login.WebLife - time.Second)
	same(t, "website used again", run(e.devices.RemoveUnused), "")
	used.refreshWith(used.refresh).want(t, 200, "")
	e.clock.Advance(11 * time.Minute) // the phone was not used for 14 days
	same(t, "unused phone", run(e.devices.RemoveUnused), "removed "+used.device+" unused")
	c.send("GET", "/v1/me", nil).want(t, 200, "") // the phone itself stays

	other := e.newUser(t)
	website := other.linkWebsite(t)
	e.events(t)
	e.clock.Advance(login.WebLife)
	other.refreshWith(other.refresh).want(t, 200, "")
	same(t, "unused website", run(e.devices.RemoveUnused), "removed "+website.device+" unused")
}

func testBadRequests(t *testing.T, e *env) {
	c := e.newUser(t)
	install := uuid.NewString()
	for i, tt := range []struct {
		method, path string
		body         any
	}{
		{"POST", "/v1/auth/otp", dict{"phone": "12345", "install_id": install}},
		{"POST", "/v1/auth/otp", dict{"phone": "+15", "install_id": install}},
		{"POST", "/v1/auth/otp", dict{"phone": c.phone, "install_id": "x"}},
		{"POST", "/v1/auth/otp", "text"},
		{"POST", "/v1/auth/verify", dict{"challenge_id": install, "install_id": install, "code": "12345", "device_name": "x"}},
		{"POST", "/v1/auth/verify", dict{"challenge_id": install, "install_id": install, "code": "12345a", "device_name": "x"}},
		{"POST", "/v1/auth/verify", dict{"challenge_id": install, "install_id": install, "code": "123456", "device_name": " "}},
		{"POST", "/v1/link/sessions", dict{"device_name": "a\x00b"}},
		{"POST", "/v1/link/approve", dict{}},
		{"PATCH", "/v1/me", dict{"display_name": "  "}},
		{"PATCH", "/v1/me", dict{"display_name": strings.Repeat("ä", 51)}},
		{"PATCH", "/v1/me", dict{"display_name": "a\x00"}},
		{"PATCH", "/v1/me", dict{"about": strings.Repeat("ä", 141)}},
		{"PATCH", "/v1/me", dict{"avatar_file_id": "x"}},
		{"PATCH", "/v1/me", dict{"avatar_file_id": 5}},
		{"GET", "/v1/users", nil},
		{"GET", "/v1/users?ids=x", nil},
		{"GET", "/v1/users?ids=" + strings.Repeat(install+",", 100) + install, nil},
		{"PUT", "/v1/blocks/x", nil},
		{"PUT", "/v1/blocks/" + c.user, nil},
		{"POST", "/v1/contacts/match", dict{"phones": make([]string, 1001)}},
		{"POST", "/v1/contacts/match", dict{"phones": []string{strings.Repeat("1", 70_000)}}},
	} {
		if r := c.send(tt.method, tt.path, tt.body); r.Status != 400 || r.code() != "invalid" {
			t.Errorf("request %d, %s %s: got %v", i, tt.method, tt.path[:min(len(tt.path), 40)], r)
		}
	}
	c.send("GET", "/v1/unknown", nil).want(t, 404, "not_found")
	c.send("PATCH", "/v1/me", dict{"display_name": strings.Repeat("ä", 50), "about": strings.Repeat("ä", 140), "more": 1}).want(t, 200, "")
}

func testContacts(t *testing.T, e *env) {
	c, friend := e.newUser(t), e.newUser(t)
	spaced := friend.phone[:3] + " " + friend.phone[3:]
	r := c.send("POST", "/v1/contacts/match", dict{"phones": []string{spaced, e.newPhone().phone, "junk", friend.phone}}).want(t, 200, "")
	matches := r.Body["matches"].([]any)
	same(t, "matches", len(matches), 1)
	same(t, "user_id", matches[0].(dict)["user_id"], any(friend.user))
	same(t, "phone", matches[0].(dict)["phone"], any(spaced)) // as it was sent
	same(t, "checks_left", r.Body["checks_left"], any(float64(contactLimit-4)))

	thousand := make([]string, 1000)
	for i := range thousand {
		thousand[i] = fmt.Sprintf("+91981%07d", i)
	}
	var wg sync.WaitGroup // 4 + 6,000 at once: only 4 requests fit
	statuses := make([]int, 6)
	for i := range statuses {
		wg.Go(func() { statuses[i] = c.send("POST", "/v1/contacts/match", dict{"phones": thousand}).Status })
	}
	wg.Wait()
	slices.Sort(statuses)
	same(t, "statuses", fmt.Sprint(statuses), "[200 200 200 200 429 429]")
	r = c.send("POST", "/v1/contacts/match", dict{"phones": thousand[:996]}).want(t, 200, "")
	same(t, "checks_left", r.Body["checks_left"], any(0.0))
	limited := c.send("POST", "/v1/contacts/match", dict{"phones": thousand[:1]}).want(t, 429, "contact_limit")
	wait, _ := limited.errorField("retry_after_ms").(float64)
	if wait <= 0 || wait > float64((24*time.Hour).Milliseconds()) {
		t.Fatalf("retry_after_ms = %v", wait)
	}
	e.clock.Advance(time.Duration(math.Ceil(wait))*time.Millisecond + time.Millisecond)
	c.send("POST", "/v1/contacts/match", dict{"phones": thousand}).want(t, 200, "")
	same(t, "unknown numbers stored", query[int](t, e, `SELECT count(*) FROM phone_numbers`), 2)
}
