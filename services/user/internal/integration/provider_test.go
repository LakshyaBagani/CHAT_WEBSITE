//go:build integration

package integration

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/user"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
)

const providerCode = "482913"

// codeProvider is a stand-in for Twilio Verify: a right code works once.
type codeProvider struct {
	mu            sync.Mutex
	valid         map[string]bool
	starts, asked int
	down          bool
}

func (p *codeProvider) Start(_ context.Context, to user.Number) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.starts++
	if p.down {
		return errDown
	}
	p.valid[to.Reveal()] = true
	return nil
}

func (p *codeProvider) Check(_ context.Context, to user.Number, code logging.OTP) (bool, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.asked++
	if p.down {
		return false, errDown
	}
	if !p.valid[to.Reveal()] {
		return false, user.Refuse(user.Expired, "The code has expired. Ask for a new one.")
	}
	if code.Reveal() != providerCode {
		return false, nil
	}
	delete(p.valid, to.Reveal())
	return true, nil
}

func (e *env) useProvider() *codeProvider {
	p := &codeProvider{valid: map[string]bool{}}
	e.codes.Provider = p
	e.secret(providerCode)
	return p
}

func testProviderCodes(t *testing.T, e *env) {
	p := e.useProvider()
	c := e.newPhone()
	challenge := c.askCode().want(t, 202, "").text("challenge_id")
	same(t, "our own SMS", e.sms.code(c.phone), "")
	same(t, "stored hashes", query[int](t, e, `SELECT count(code_hash) FROM otp_challenges`), 0)

	// An outage is not a guess.
	p.down = true
	c.verify(challenge, providerCode, false).want(t, 503, "unavailable")
	p.down = false
	same(t, "tries_left", c.verify(challenge, "000000", false).want(t, 400, "wrong_code").errorField("tries_left"), any(2.0))

	// Another install does not even reach the provider.
	asked := p.asked
	c.again().verify(challenge, providerCode, false).want(t, 410, "expired")
	same(t, "asked", p.asked, asked)

	// The provider accepts a code once. The app may still repeat the request.
	first := c.verify(challenge, providerCode, false).want(t, 200, "")
	again := c.verify(challenge, providerCode, false).want(t, 200, "")
	same(t, "device", again.text("device_id"), first.text("device_id"))
	same(t, "asked", p.asked, asked+1)
	c.verify(challenge, "000000", false).want(t, 400, "wrong_code")
	c.take(first)

	// Deleting the account takes the same way.
	challenge = c.send("POST", "/v1/account/delete-code", nil).want(t, 202, "").text("challenge_id")
	c.send("DELETE", "/v1/account", dict{"challenge_id": challenge, "code": "000000"}).want(t, 400, "wrong_code")
	c.send("DELETE", "/v1/account", dict{"challenge_id": challenge, "code": providerCode}).want(t, 204, "")
}

func testProviderLimits(t *testing.T, e *env) {
	p := e.useProvider()
	c := e.newPhone()
	challenge := c.askCode().want(t, 202, "").text("challenge_id")
	c.verify(challenge, "000000", false).want(t, 400, "wrong_code")
	c.verify(challenge, "000000", false).want(t, 400, "wrong_code")
	c.verify(challenge, "000000", false).want(t, 429, "wait")
	c.verify(challenge, providerCode, false).want(t, 429, "wait")
	same(t, "asked", p.asked, 3) // nobody guesses while waiting
	e.clock.Advance(5 * time.Minute)
	c.verify(challenge, providerCode, false).want(t, 410, "expired")
	same(t, "asked", p.asked, 3)

	d := e.newPhone()
	for range 3 {
		challenge = d.askCode().want(t, 202, "").text("challenge_id")
	}
	starts := p.starts
	d.askCode().want(t, 429, "otp_limit") // and no SMS is paid for
	same(t, "starts", p.starts, starts)
	e.clock.Advance(5*time.Minute + time.Second)
	d.verify(challenge, providerCode, false).want(t, 410, "expired")

	// Many guesses at once: at most 3 count, and the right one is then too late.
	f := e.newPhone()
	challenge = f.askCode().want(t, 202, "").text("challenge_id")
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() { f.verify(challenge, "000000", false) })
	}
	wg.Wait()
	same(t, "status", f.verify(challenge, providerCode, false).Status, 429)
}

func testDemoNumbers(t *testing.T, e *env) {
	p := e.useProvider()
	c := e.newPhone()
	c.phone = "+14155550123"
	r := c.askCode().want(t, 202, "")
	same(t, "demo code while demos are off", r.text("demo_code"), "")
	same(t, "starts", p.starts, 1)

	e.codes.Demo = true
	r = c.askCode().want(t, 202, "")
	code := r.text("demo_code")
	e.secret(code)
	same(t, "starts", p.starts, 1) // nothing is sent
	c.verify(r.text("challenge_id"), wrong(code), false).want(t, 400, "wrong_code")
	c.take(c.verify(r.text("challenge_id"), code, false).want(t, 200, ""))
	same(t, "asked", p.asked, 0)

	// A real number never gets its code in the answer.
	r = e.newPhone().askCode().want(t, 202, "")
	if _, shown := r.Body["demo_code"]; shown {
		t.Error("the answer shows the code of a real number")
	}
	same(t, "starts", p.starts, 2)
}
