// Package access lets only those in who know the secret of the test.
package access

import (
	"crypto/subtle"
	"fmt"
	"net/http"
)

// Token is the secret that all parts of a test share.
type Token string

const shortest = 16

// Variable is where all programs find the token.
const Variable = "LOAD_TOKEN"

// Check refuses a missing or short token.
func (t Token) Check() error {
	if len(t) < shortest {
		return fmt.Errorf("%s must have at least %d characters", Variable, shortest)
	}
	return nil
}

func (t Token) header() string { return "Bearer " + string(t) }

// Sign puts the token into a request.
func (t Token) Sign(r *http.Request) { r.Header.Set("Authorization", t.header()) }

// Guard lets only requests with the token through. A token that is not good
// lets nobody through.
func (t Token) Guard(next http.Handler) http.Handler {
	want := []byte(t.header())
	good := t.Check() == nil
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !good || subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), want) != 1 {
			http.Error(w, "the token is wrong", http.StatusUnauthorized)
			return
		}
		next.ServeHTTP(w, r)
	})
}
