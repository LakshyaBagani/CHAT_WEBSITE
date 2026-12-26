// Package logs keeps the log lines of all machines of a test and finds them
// again: by time, machine, cluster, service, level and text.
package logs

import (
	"encoding/json"
	"fmt"
	"regexp"
	"strings"
	"time"
)

// Level says how bad a line is.
type Level string

// The levels, from the least to the worst.
const (
	Debug Level = "debug"
	Info  Level = "info"
	Warn  Level = "warn"
	Error Level = "error"
)

var ranks = map[Level]int{Debug: 0, Info: 1, Warn: 2, Error: 3}

// AtLeast reports whether l is as bad as other, or worse.
func (l Level) AtLeast(other Level) bool { return ranks[l] >= ranks[other] }

// Known reports whether l is one of the levels.
func (l Level) Known() bool { _, ok := ranks[l]; return ok }

// Entry is one line of a program.
type Entry struct {
	Time    time.Time `json:"t"`
	Cluster string    `json:"cluster,omitempty"` // the monitor adds it
	Host    string    `json:"host,omitempty"`    // and this
	Service string    `json:"service"`
	Level   Level     `json:"level"`
	Text    string    `json:"text"`
}

// words are how programs name their levels.
var words = map[string]Level{
	"TRACE": Debug, "DEBUG": Debug, "INFO": Info, "NOTICE": Info, "LOG": Info, "STATEMENT": Info, "DETAIL": Info, "HINT": Info, "CONTEXT": Info,
	"WARN": Warn, "WARNING": Warn,
	"ERROR": Error, "ERR": Error, "SEVERE": Error, "CRITICAL": Error, "FATAL": Error, "PANIC": Error,
}

var (
	// The first word like this in the head of a line is its level.
	word = regexp.MustCompile(`\b(TRACE|DEBUG|INFO|NOTICE|WARN|WARNING|ERROR|SEVERE|CRITICAL|FATAL|PANIC)\b|\b(LOG|STATEMENT|DETAIL|HINT|CONTEXT): |\[(trace|debug|info|warning|error|critical)\]`)
	// "1:M 25 Dec 2026 20:29:12.249 # text"
	redis = regexp.MustCompile(`^\d+:[A-Z] \d{1,2} \w{3} \d{4} [\d:.]+ ([.*#-]) `)
	crash = regexp.MustCompile(`^(panic: |fatal error: |SIG[A-Z]+: |Traceback |Exception in thread )`)
	// Part of the entry before: the next line of a stack.
	more = regexp.MustCompile(`^(\s+\S|Caused by: |Suppressed: |goroutine \d+ \[|created by |[\w./*()]+\(.*\)$|java\.|org\.apache\.|\})`)
)

const head = 160 // bytes in which a level is looked for

// LevelOf reads the level of a line. A line that belongs to the one before has
// the same level, which is before.
func LevelOf(text string, before Level) Level {
	if strings.HasPrefix(text, "{") {
		if l, ok := structured(text); ok {
			return l
		}
	}
	if crash.MatchString(text) {
		return Error
	}
	if m := redis.FindStringSubmatch(text); m != nil {
		return map[string]Level{".": Debug, "-": Debug, "*": Info, "#": Warn}[m[1]]
	}
	if before != "" && more.MatchString(text) {
		return before
	}
	if m := word.FindStringSubmatch(text[:min(len(text), head)]); m != nil {
		return words[strings.ToUpper(m[1]+m[2]+m[3])]
	}
	return Info
}

// structured reads the level of a line in JSON.
func structured(text string) (Level, bool) {
	var line struct {
		Level  any    `json:"level"`
		Status any    `json:"status"` // the gateway writes no level
		Flags  string `json:"flags"`
		Method string `json:"method"`
	}
	if json.Unmarshal([]byte(text), &line) != nil {
		return "", false
	}
	if name, ok := line.Level.(string); ok {
		l, ok := words[strings.ToUpper(name)]
		return l, ok
	}
	status, ok := line.Status.(float64)
	switch {
	case !ok || line.Method == "":
		return "", false
	case status >= 500 || status == 0:
		return Error, true
	case status >= 400 && status != 429 && (line.Flags == "" || line.Flags == "-"):
		return Info, true // an answer to a wrong question
	default:
		return Warn, true // it was slow, broke off or was one too many
	}
}

var (
	ids     = regexp.MustCompile(`[0-9a-fA-F]{8}-[0-9a-fA-F-]{27}|\b[0-9a-fA-F]{12,}\b|\b0x[0-9a-fA-F]+\b`)
	numbers = regexp.MustCompile(`\d+(\.\d+)?`)
	stamp   = regexp.MustCompile(`^(\[?\d{4}-\d\d-\d\d[T ][\d:.,]+(Z|[+-]\d{4}| UTC)?\]?|\d+:[A-Z] \d{1,2} \w{3} \d{4} [\d:.]+)\s*`)
)

const longestKind = 200

// Kind is the text of a line without what is different each time, so that the
// same problem has the same kind.
func (e Entry) Kind() string {
	text := e.Text
	if strings.HasPrefix(text, "{") {
		var line map[string]any
		if json.Unmarshal([]byte(text), &line) == nil {
			var parts []string
			for _, key := range []string{"msg", "message", "method", "path", "route", "dependency", "operation", "status", "result", "code", "reason", "flags", "err", "error"} {
				if v, ok := line[key]; ok && v != nil && v != "" {
					parts = append(parts, fmt.Sprint(v))
				}
			}
			if len(parts) > 0 {
				return short(numbers.ReplaceAllStringFunc(ids.ReplaceAllString(strings.Join(parts, " "), "*"), keepStatus))
			}
		}
	}
	text = stamp.ReplaceAllString(text, "")
	return short(numbers.ReplaceAllString(ids.ReplaceAllString(text, "*"), "#"))
}

// keepStatus leaves numbers that look like the status of HTTP: 503 is another
// problem than 429.
func keepStatus(n string) string {
	if len(n) == 3 && n >= "400" && n <= "599" {
		return n
	}
	return "#"
}

func short(text string) string {
	text = strings.Join(strings.Fields(text), " ")
	if len(text) > longestKind {
		return strings.ToValidUTF8(text[:longestKind], "") + "…"
	}
	return text
}
