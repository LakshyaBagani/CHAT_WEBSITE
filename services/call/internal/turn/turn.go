// Package turn makes passes for the TURN relay.
package turn

import (
	"crypto/hmac"
	"crypto/sha1"
	"encoding/base64"
	"slices"
	"strconv"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/call/internal/call"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
)

const life = time.Hour

// Relay is a TURN server that shares a secret with us.
type Relay struct {
	urls   []string
	secret logging.Secret
}

// New makes a Relay. The apps get the URLs as they are.
func New(urls []string, secret logging.Secret) *Relay {
	return &Relay{urls: slices.Clone(urls), secret: secret}
}

// Access makes a pass for one user by the rule of coturn's REST API: the user
// name says when it ends, and the password is its HMAC-SHA1.
func (r *Relay) Access(u call.UserID, now time.Time) call.ICE {
	expires := time.Unix(now.Add(life).Unix(), 0)
	name := strconv.FormatInt(expires.Unix(), 10) + ":" + u.String()
	mac := hmac.New(sha1.New, []byte(r.secret.Reveal()))
	mac.Write([]byte(name))
	return call.ICE{
		URLs: slices.Clone(r.urls), Username: name, Expires: expires,
		Credential: logging.NewSecret(base64.StdEncoding.EncodeToString(mac.Sum(nil))),
	}
}
