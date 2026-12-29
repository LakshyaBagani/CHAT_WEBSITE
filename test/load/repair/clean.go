package repair

import (
	"regexp"
	"strings"
	"unicode"
)

const longestText = 2000 // bytes of an answer that are kept: its end

const removed = "[removed]"

const (
	names = `passw(?:or)?d|passwd|secret|token|credential|authorization|cookie|api[_-]?key|access[_-]?key|private[_-]?key|pepper|salt`
	value = `(?:"[^"\n]*"|'[^'\n]*'|[^\s,;&"']+)`
)

// secrets are what must never be written anywhere, whoever has printed it. The
// first group stays.
var secrets = []*regexp.Regexp{
	regexp.MustCompile(`(?s)()-----BEGIN [A-Z ]*PRIVATE KEY-----.*?(?:-----END [A-Z ]*PRIVATE KEY-----|$)`),
	// password=x, "token": "x", Authorization: Bearer x
	regexp.MustCompile(`(?i)([\w.-]*(?:` + names + `)[\w.-]*["']?\s*[:=]\s*(?:bearer\s+|basic\s+)?)` + value),
	regexp.MustCompile(`(?i)(--?[\w.-]*(?:` + names + `)[\w.-]*\s+)` + value), // --password x
	regexp.MustCompile(`(?i)(\bbearer\s+)` + value),
	regexp.MustCompile(`(?i)(\w+://)[^\s/@]+@`),                             // a login in an address
	regexp.MustCompile(`()\b(?:AKIA|ASIA|AROA|AIDA)[A-Z0-9]{12,}\b`),        // keys and roles of AWS
	regexp.MustCompile(`()\beyJ[\w-]+\.[\w-]+(?:\.[\w-]*)?`),                // a token of a user
	regexp.MustCompile(`()\b[\w.+-]+@[\w-]+(?:\.[\w-]+)+\b`),                // an email address
	regexp.MustCompile(`()\+\d{8,15}\b`),                                    // a phone number
	regexp.MustCompile(`(^|[^\d.])\d{12}\b`),                                // an account of AWS
	regexp.MustCompile(`(sha256:[0-9a-f]{12})[0-9a-f]*`),                    // an image: the start is enough
	regexp.MustCompile(`()[A-Za-z0-9+/_-]{40,}={0,2}|\b[0-9a-fA-F]{32,}\b`), // anything else that looks like a key
}

var colours = regexp.MustCompile(`\x1b(?:\[[0-?]*[ -/]*[@-~]|\][^\x07\x1b]*(?:\x07|\x1b\\)|.)`)

// clean makes text of a machine safe to write down: no secrets, no control
// characters, and only the end if it is long. It is data for people to read, and
// nothing here ever acts on what it says.
func clean(text string) string {
	text = colours.ReplaceAllString(strings.ToValidUTF8(text, "?"), "")
	text = strings.Map(func(r rune) rune {
		if r == '\n' || r == '\t' || unicode.IsPrint(r) {
			return r
		}
		return -1
	}, text)
	for _, s := range secrets {
		text = s.ReplaceAllString(text, "${1}"+removed)
	}
	text = strings.TrimSpace(text)
	if cut := len(text) - longestText; cut > 0 {
		text = "…" + strings.ToValidUTF8(text[cut:], "")
	}
	return text
}

// cleaned is an error whose text can be written down.
type cleaned struct{ err error }

func (c cleaned) Error() string { return clean(c.err.Error()) }
func (c cleaned) Unwrap() error { return c.err }
