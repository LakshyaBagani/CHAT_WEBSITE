// Package login has the login by SMS code, and the sessions and tokens of
// devices.
package login

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"fmt"
	"math/big"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/metrics"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/postgres"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/user"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
)

const (
	codeDigits   = 6
	codeLife     = 5 * time.Minute
	codesPerHour = 3 // for each number
	triesPerCode = 3
)

// waitAfter says how long an install waits after its n-th round of 3 wrong
// guesses.
func waitAfter(round int) time.Duration {
	switch round {
	case 1:
		return 5 * time.Minute
	case 2:
		return time.Hour
	case 3:
		return 12 * time.Hour
	default:
		return 24 * time.Hour
	}
}

// SMSSender sends one text message.
type SMSSender interface {
	Send(ctx context.Context, to user.Number, text string) error
}

// CodeProvider makes, sends and checks codes itself. A refusal from it goes to
// the caller. It can call a right code right only once.
type CodeProvider interface {
	Start(ctx context.Context, to user.Number) error
	Check(ctx context.Context, to user.Number, code logging.OTP) (bool, error)
}

// CodesDeps are what the codes need. Either SMS or Provider is set.
type CodesDeps struct {
	DB       *postgres.DB
	SMS      SMSSender    // sends the codes that are made here
	Provider CodeProvider // makes the codes itself
	Demo     bool         // fictional numbers get their code in the answer
	// Pepper goes into the hashes of the codes, so that the database alone does
	// not reveal them.
	Pepper  logging.Secret
	Metrics *metrics.Metrics
	Now     func() time.Time
}

// Codes sends codes by SMS and checks them. The limits are the same for every
// purpose and every way of sending.
type Codes struct{ CodesDeps }

// NewCodes makes it.
func NewCodes(d CodesDeps) *Codes { return &Codes{d} }

// Sent is a code on its way.
type Sent struct {
	Challenge user.ChallengeID
	ExpiresAt time.Time
	DemoCode  logging.OTP // empty for a real number: only its owner may see the code
}

// Request sends a new code to a number. The code counts even if the SMS fails:
// otherwise a broken provider could be used to send without a limit.
func (c *Codes) Request(ctx context.Context, n user.Number, install user.InstallID, purpose postgres.Purpose) (Sent, error) {
	sent, err := c.request(ctx, n, install, purpose)
	c.Metrics.OTPSent.WithLabelValues(result(err)).Inc()
	return sent, err
}

func (c *Codes) request(ctx context.Context, n user.Number, install user.InstallID, purpose postgres.Purpose) (Sent, error) {
	now := dbTime(c.Now())
	id, err := user.NewID[user.ChallengeID]()
	if err != nil {
		return Sent{}, err
	}
	challenge := postgres.Challenge{
		ID: id, Number: n, Install: install, Purpose: purpose, CreatedAt: now, ExpiresAt: now.Add(codeLife),
	}
	demo := c.Demo && n.Fictional()
	ownCode := demo || c.Provider == nil
	var code logging.OTP
	if ownCode {
		if code, err = newCode(); err != nil {
			return Sent{}, err
		}
		challenge.CodeHash = c.hash(id, code)
	}
	err = c.DB.InTx(ctx, "store_code", func(ctx context.Context, tx *postgres.Tx) error {
		if err := tx.LockInstall(ctx, install); err != nil {
			return err
		}
		if err := refuseWaiting(ctx, tx, install, now); err != nil {
			return err
		}
		if err := tx.LockNumber(ctx, n); err != nil {
			return err
		}
		count, oldest, err := tx.CodesSince(ctx, n, now.Add(-time.Hour))
		if err != nil {
			return err
		}
		if count >= codesPerHour {
			return &user.Refusal{
				Code: user.OTPLimit, Message: "Too many codes for this number. Try again later.",
				RetryAfter: oldest.Add(time.Hour).Sub(now),
			}
		}
		return tx.ReplaceChallenge(ctx, challenge)
	})
	if err != nil {
		return Sent{}, err
	}
	sent := Sent{Challenge: id, ExpiresAt: challenge.ExpiresAt}
	switch {
	case demo:
		sent.DemoCode = code
	case ownCode:
		err = c.SMS.Send(ctx, n, message(code, purpose))
	default:
		err = c.Provider.Start(ctx, n)
	}
	if err != nil {
		return Sent{}, fmt.Errorf("send code: %w", err)
	}
	return sent, nil
}

func message(code logging.OTP, purpose postgres.Purpose) string {
	if purpose == postgres.DeleteAccount {
		return code.Reveal() + " is the code to DELETE your chat account. Never share it."
	}
	return code.Reveal() + " is your chat login code. Never share it."
}

// Attempt is one try to use a code.
type Attempt struct {
	Challenge user.ChallengeID
	Install   user.InstallID
	Code      logging.OTP
}

// Confirm must run before the transaction with Check. It asks the provider about
// a code that only the provider knows, and stores the hash of a right one, so
// that Check decides about every code in the same way. A wrong code is no error
// here: Check counts it.
func (c *Codes) Confirm(ctx context.Context, a Attempt, purpose postgres.Purpose, now time.Time) error {
	if c.Provider == nil {
		return nil
	}
	// A guess counts even if the caller hangs up while it is checked.
	ctx = context.WithoutCancel(ctx)
	var ask *user.Number
	err := c.DB.InTx(ctx, "read_code", func(ctx context.Context, tx *postgres.Tx) error {
		if err := refuseWaiting(ctx, tx, a.Install, now); err != nil {
			return err
		}
		challenge, err := tx.LockChallenge(ctx, a.Challenge, a.Install, purpose)
		if errors.Is(err, postgres.ErrNotFound) {
			return errCodeOver
		}
		if err == nil && challenge.CodeHash == nil && !isOver(challenge, now) {
			ask = &challenge.Number
		}
		return err
	})
	if err != nil || ask == nil {
		return err
	}
	right, err := c.Provider.Check(ctx, *ask, a.Code)
	if err != nil {
		return fmt.Errorf("check code: %w", err)
	}
	if !right {
		return nil
	}
	return c.DB.InTx(ctx, "store_code_hash", func(ctx context.Context, tx *postgres.Tx) error {
		return tx.SetCodeHash(ctx, a.Challenge, c.hash(a.Challenge, a.Code))
	})
}

func isOver(c postgres.Challenge, now time.Time) bool {
	return c.WrongTries >= triesPerCode || now.After(c.ExpiresAt)
}

// Check compares a code inside the caller's transaction. A wrong code returns a
// refusal wrapped in postgres.Keep, so that the try is counted; the caller must
// return it as it is.
//
// A right code can be checked again until it expires. UsedAt tells the caller
// that this happened: it is nil only the first time.
func (c *Codes) Check(ctx context.Context, tx *postgres.Tx, a Attempt, purpose postgres.Purpose, now time.Time) (postgres.Challenge, error) {
	var none postgres.Challenge
	if err := tx.LockInstall(ctx, a.Install); err != nil {
		return none, err
	}
	if err := refuseWaiting(ctx, tx, a.Install, now); err != nil {
		return none, err
	}
	// Another install, or another purpose, finds nothing: the answer does not
	// tell whether the code exists.
	challenge, err := tx.LockChallenge(ctx, a.Challenge, a.Install, purpose)
	if errors.Is(err, postgres.ErrNotFound) {
		return none, errCodeOver
	}
	if err != nil {
		return none, err
	}
	if isOver(challenge, now) {
		return none, errCodeOver
	}
	if hmac.Equal(challenge.CodeHash, c.hash(a.Challenge, a.Code)) {
		if err := tx.MarkUsed(ctx, challenge.ID, now); err != nil {
			return none, err
		}
		return challenge, tx.ClearInstallWait(ctx, a.Install)
	}

	if err := tx.CountWrongTry(ctx, challenge.ID); err != nil {
		return none, err
	}
	if left := triesPerCode - challenge.WrongTries - 1; left > 0 {
		return none, postgres.Keep(&user.Refusal{Code: user.WrongCode, Message: "The code is wrong.", TriesLeft: left})
	}
	round, _, err := tx.InstallWait(ctx, a.Install)
	if err != nil {
		return none, err
	}
	wait := waitAfter(round + 1)
	if err := tx.SetInstallWait(ctx, a.Install, round+1, now.Add(wait)); err != nil {
		return none, err
	}
	return none, postgres.Keep(errWait(wait))
}

var errCodeOver = user.Refuse(user.Expired, "The code has expired. Ask for a new one.")

func errWait(left time.Duration) *user.Refusal {
	return &user.Refusal{Code: user.Wait, Message: "Too many wrong codes. Wait before you try again.", RetryAfter: left}
}

func refuseWaiting(ctx context.Context, tx *postgres.Tx, install user.InstallID, now time.Time) error {
	_, until, err := tx.InstallWait(ctx, install)
	if err != nil {
		return err
	}
	if now.Before(until) {
		return errWait(until.Sub(now))
	}
	return nil
}

func (c *Codes) hash(id user.ChallengeID, code logging.OTP) []byte {
	h := hmac.New(sha256.New, []byte(c.Pepper.Reveal()))
	h.Write([]byte(id.String()))
	h.Write([]byte(code.Reveal()))
	return h.Sum(nil)
}

func newCode() (logging.OTP, error) {
	n, err := rand.Int(rand.Reader, big.NewInt(1_000_000))
	if err != nil {
		return logging.OTP{}, fmt.Errorf("make code: %w", err)
	}
	return logging.NewSecret(fmt.Sprintf("%0*d", codeDigits, n)), nil
}

// ParseCode accepts what can be a code. Anything else is a mistake of the app
// and does not count as a guess.
func ParseCode(text string) (logging.OTP, error) {
	if len(text) != codeDigits {
		return logging.OTP{}, errors.New("not a code of 6 digits")
	}
	for _, r := range text {
		if r < '0' || r > '9' {
			return logging.OTP{}, errors.New("not a code of 6 digits")
		}
	}
	return logging.NewSecret(text), nil
}

// dbTime drops what PostgreSQL cannot store, so that a time can be compared
// with itself after it was read back.
func dbTime(t time.Time) time.Time { return t.UTC().Truncate(time.Microsecond) }

// result is the metric label for the end of a request.
func result(err error) string {
	var refusal *user.Refusal
	switch {
	case err == nil:
		return "ok"
	case errors.As(err, &refusal):
		return string(refusal.Code)
	default:
		return "error"
	}
}
