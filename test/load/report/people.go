package report

import (
	"fmt"
	"maps"
	"math"
	"path/filepath"
	"slices"
	"strings"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/control"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/gate"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/phone"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/stats"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/talk"
)

// Names in the windows of a run that imitates a day. A family or a class of texts
// comes after the first four.
const (
	dueOf       = "due_"
	confirmedOf = "confirmed_"
	tickOf      = "tick_"
	copiesOfOne = "copies_"

	filesDue    = "files_due"
	filesSent   = "files_sent"
	filesLate   = "files_late"
	filesFailed = "files_failed"
	bytesUp     = "bytes_up"
	bytesDown   = "bytes_down"
	filesOpened = "files_opened"
	filesBroken = "files_broken"
)

// awayPlan is the share of the copies that the plan wants for people who are away.
const awayPlan = 0.10

// Family is what a run has shown about one kind of messages or actions.
type Family struct {
	Name      string       `json:"name"`
	Action    bool         `json:"action,omitempty"` // it is no original message
	Due       int64        `json:"offered"`
	Confirmed int64        `json:"confirmed"`
	Copies    int64        `json:"copies"`
	Tick95    stats.Number `json:"tick_p95_ms"`
	Tick99    stats.Number `json:"tick_p99_ms"`
	Bytes     int64        `json:"text_bytes"` // of texts and captions, from the audit
	Missing   int64        `json:"missing_copies"`
	audited   bool
}

// people reads what a run that imitates a day has besides its load.
func (r *Report) people(run string) {
	var p talk.Profile
	if err := read(filepath.Join(run, control.WorkloadFile), &p); err != nil {
		if !missingFile(err) { // a run without it wrote texts of one size
			r.miss("What people should say and do is not known", err)
		}
		return
	}
	r.talk = &p
	counts, calm := gate.Sum, r.steady()
	for _, f := range talk.Families() {
		name := f.String()
		x := Family{Name: name, Action: f.Action(), Due: counts(r.windows, dueOf+name), Confirmed: counts(r.windows, confirmedOf+name), Copies: counts(r.windows, copiesOfOne+name)}
		took := gate.Times(calm, tickOf+name)
		x.Tick95, x.Tick99 = stats.Number(took.Millis(0.95)), stats.Number(took.Millis(0.99))
		if a := r.Result.Audit; a != nil && a.Families[name] != nil {
			x.audited, x.Bytes, x.Missing = true, a.Families[name].Bytes, a.Families[name].Missing
		}
		if x.Due+x.Confirmed+x.Copies > 0 || x.audited {
			r.Families = append(r.Families, x)
		}
	}
}

// known says whether a count is in the numbers at all. One that was never made is
// not zero.
func (r *Report) known(name string) bool {
	for _, w := range r.windows {
		if _, ok := w.Counts[name]; ok {
			return true
		}
	}
	return false
}

// steady are the windows of the loads that were healthy, without those in which old
// work was still waiting. Times over the whole run would only show how long the
// failed loads were.
func (r *Report) steady() (all []stats.Window) {
	names := map[int]step{}
	for _, p := range r.parts() {
		maps.Copy(names, r.steps(p.phase))
	}
	for _, s := range r.Result.Stages {
		if what := names[s.Index]; s.Verdict == control.Met && what != goingBack && what != afterBurst && what != easyStep && what != repairStep {
			all = append(all, within(r.windows, s.From, s.To)...)
		}
	}
	return all
}

// millis writes a time with its unit, if there was one.
func millis(n stats.Number) string {
	if text := ms(n); text != "–" {
		return text + " ms"
	}
	return "–"
}

func (r *Report) count(name string) string {
	if !r.known(name) && !(strings.HasPrefix(name, "files_") && r.known("files_due")) { // a worker counts what goes wrong when it does
		return "not counted"
	}
	return whole(float64(gate.Sum(r.windows, name)))
}

func (r *Report) family(f talk.Family) Family {
	for _, x := range r.Families {
		if x.Name == f.String() {
			return x
		}
	}
	return Family{Name: f.String(), Tick95: nothing, Tick99: nothing}
}

func percent(part, all float64) string {
	if all <= 0 || math.IsNaN(part) {
		return "–"
	}
	return fmt.Sprintf("%.3g%%", 100*part/all)
}

func size(bytes float64) string {
	for _, x := range []struct {
		least float64
		name  string
	}{{1e12, "TB"}, {1e9, "GB"}, {1e6, "MB"}, {1e3, "KB"}} {
		if bytes >= x.least {
			return fmt.Sprintf("%.3g %s", bytes/x.least, x.name)
		}
	}
	return fmt.Sprintf("%.0f bytes", bytes)
}

// originals are the messages of a day that people have written themselves.
func (r *Report) originals() (n float64) {
	for _, x := range r.Families {
		if !x.Action {
			n += float64(x.Due)
		}
	}
	return n
}

func (r *Report) day(line func(string, ...any)) {
	if r.talk == nil {
		return
	}
	line("\n## What people wrote and did\n")
	line("**The mix is our own assumption. Nobody has measured it at a messenger, and it says nothing about how people use one.** *Planned* is from `%s`, *measured* was counted by the phones or found by the audit. All of it was drawn with `%s` from the seed %d, so the same run can be made again.\n", control.WorkloadFile, r.talk.Algorithm, r.talk.Seed)
	if len(r.windows) == 0 {
		line("Nothing was measured.")
		return
	}
	r.messageKinds(line)
	r.texts(line)
	r.actions(line)
	r.files(line)
	r.whoWrote(line)
}

func (r *Report) messageKinds(line func(string, ...any)) {
	line("### Original messages, by what they hold (measured)\n")
	line("Numbers are of the whole run. Times are only of healthy loads, without the first minutes after a failure or a burst.\n")
	line("| Kind | Offered | Share | Confirmed | Copies shown | Single tick p95 | p99 | Text or caption | Missing copies |\n|---|---:|---:|---:|---:|---:|---:|---:|---:|")
	all := r.originals()
	for _, x := range r.Families {
		if x.Action {
			continue
		}
		text, missing := "–", "–"
		if x.audited {
			text, missing = size(float64(x.Bytes)), whole(float64(x.Missing))
		}
		line("| %s | %s | %s | %s | %s | %s | %s | %s | %s |", kindName(x.Name), whole(float64(x.Due)), percent(float64(x.Due), all), whole(float64(x.Confirmed)), whole(float64(x.Copies)), millis(x.Tick95), millis(x.Tick99), text, missing)
	}
}

func kindName(family string) string {
	switch family {
	case talk.Fixed.String():
		return "text of a fixed size"
	case talk.Voice.String():
		return "voice note"
	case talk.Sticker.String():
		return "sticker, sent as a photo"
	case talk.GIF.String():
		return "link to a GIF"
	}
	return family
}

// texts compares the lengths of the texts with the plan.
func (r *Report) texts(line func(string, ...any)) {
	if len(r.talk.Texts) == 0 {
		return
	}
	line("\n### Lengths of texts\n")
	line("| Class | Bytes (planned) | Share (planned) | Share (measured) | Messages (measured) |\n|---|---:|---:|---:|---:|")
	sum := 0.0
	for _, c := range r.talk.Texts {
		sum += float64(gate.Sum(r.windows, phone.TextsDue+c.Name))
	}
	for _, c := range r.talk.Texts {
		name := phone.TextsDue + c.Name
		share := "not counted"
		if r.known(name) {
			share = percent(float64(gate.Sum(r.windows, name)), sum)
		}
		line("| %s | %s to %s | %s | %s | %s |", cell(strings.ReplaceAll(c.Name, "_", " ")), whole(float64(c.Least)), whole(float64(c.Most)), percent(c.Share, 1), share, r.count(name))
	}
}

// act is something that people do, as often as for 100 original messages.
type act struct {
	name    string
	planned float64
	due     string // its count
	family  string // of an action, which has its own ticks
	missed  string
}

func (r *Report) acts() []act {
	p := r.talk
	own := func(name string, planned float64, f talk.Family) act {
		return act{name, planned, dueOf + f.String(), f.String(), ""}
	}
	return []act{
		{"answer with a quote (an original message)", p.Reply, phone.RepliesSent, "", phone.ReplyMissed},
		{"forward (an original message)", p.Forward, phone.ForwardsSent, "", phone.ForwardMissed},
		own("first reaction", p.React, talk.React),
		own("another emoji", p.React*p.Rereact, talk.Rereact),
		own("reaction taken back", p.React*p.Unreact, talk.Unreact),
		own("edit", p.Edit, talk.Edit),
		own("delete for everyone", p.Delete, talk.Delete),
	}
}

func (r *Report) actions(line func(string, ...any)) {
	line("\n### Answers, forwards, reactions, edits and deletes\n")
	line("For 100 original messages. Reactions, edits and deletes are not counted as messages anywhere in this report. Times are only of healthy loads, as above.\n")
	line("| What | Planned | Measured | Number | Confirmed | Single tick p95 | p99 | Nothing there to do it with |\n|---|---:|---:|---:|---:|---:|---:|---:|")
	all, calm := r.originals(), r.steady()
	for _, a := range r.acts() {
		measured, confirmed, missed := "not counted", "with its message", "in the sum below"
		if r.known(a.due) {
			measured = "–"
			if all > 0 {
				measured = fmt.Sprintf("%.3g", 100*float64(gate.Sum(r.windows, a.due))/all)
			}
		}
		p95, p99 := "–", "–"
		if a.family != "" {
			took := gate.Times(calm, tickOf+a.family)
			confirmed, p95, p99 = r.count(confirmedOf+a.family), millis(stats.Number(took.Millis(0.95))), millis(stats.Number(took.Millis(0.99)))
		}
		if a.missed != "" {
			missed = r.count(a.missed)
		}
		line("| %s | %.3g | %s | %s | %s | %s | %s | %s |", a.name, 100*a.planned, measured, r.count(a.due), confirmed, p95, p99, missed)
	}
	line("\nReactions, edits and deletes that were due but could not be done, because the message or the person was gone: %s. The server refused %s, for example because the message was deleted by then, and %s were sent once more. How often somebody read a chat: %s; left out: %s.",
		r.count(phone.ActionMissed), r.count(phone.ActionsRefused), r.count(phone.ActionsRetried), r.count(phone.Reads), r.count(phone.ReadMissed))
}

func (r *Report) files(line func(string, ...any)) {
	line("\n### Files\n")
	if len(r.talk.Files) > 0 {
		sum := 0.0
		for _, k := range r.talk.Files {
			sum += float64(r.family(k.Family).Due)
		}
		line("| Kind | Share of the files (planned) | Share (measured) | Messages (measured) |\n|---|---:|---:|---:|")
		for _, k := range r.talk.Files {
			n := float64(r.family(k.Family).Due)
			line("| %s | %s | %s | %s |", kindName(k.Family.String()), percent(k.Share, 1), percent(n, sum), whole(n))
		}
		line("")
	}
	line("| Files (measured) | |\n|---|---:|")
	for _, x := range []struct{ name, count string }{
		{"Due", filesDue}, {"Sent", filesSent}, {"Not ready in time: the message went out as a text", filesLate}, {"Could not be uploaded: the message went out as a text", filesFailed},
		{"Decrypted and opened, a part of the downloads", filesOpened}, {"**Broken**", filesBroken},
	} {
		line("| %s | %s |", x.name, r.count(x.count))
	}
	for _, x := range []struct{ name, count string }{{"Uploaded", bytesUp}, {"Downloaded", bytesDown}} {
		text := "not counted"
		if r.known(x.count) {
			text = size(float64(gate.Sum(r.windows, x.count)))
		}
		line("| %s | %s |", x.name, text)
	}
}

func (r *Report) whoWrote(line func(string, ...any)) {
	line("\n### Who wrote, and who was away\n")
	line("| | |\n|---|---|")
	most, at := int64(0), 0
	for _, w := range r.windows {
		if n := w.Gauges["senders"]; n > most {
			most, at = n, w.Index
		}
	}
	online := int64(0)
	for _, w := range r.windows {
		if w.Index == at {
			online = w.Gauges["online"]
		}
	}
	line("| Different people who wrote in one minute, at most (measured) | %s, %s of the %s who were online |", whole(float64(most)), percent(float64(most), float64(online)), whole(float64(online)))
	line("| Copies for people who were away when the message was written (measured) | %s; the plan wants %s |", r.away(), percent(awayPlan, 1))
}

// away is the true share of the copies for people who were not there.
func (r *Report) away() string {
	due := gate.Sum(r.windows, phone.CopiesDue)
	if due == 0 {
		return "not counted"
	}
	n := gate.Sum(r.windows, phone.AwayDue)
	return fmt.Sprintf("%s of %s copies, %s", whole(float64(n)), whole(float64(due)), percent(float64(n), float64(due)))
}

// features says what the backend has, and what this run did with it.
func (r *Report) features(line func(string, ...any)) {
	if r.talk == nil {
		return
	}
	done := func(names ...string) string {
		n, known := int64(0), false
		for _, name := range names {
			n, known = n+gate.Sum(r.windows, name), known || r.known(name)
		}
		switch {
		case !known:
			return "not counted"
		case n == 0:
			return "not used"
		}
		return "yes: " + whole(float64(n))
	}
	of := func(list ...talk.Family) string {
		var names []string
		for _, f := range list {
			names = append(names, confirmedOf+f.String())
		}
		return done(names...)
	}
	var ok []string
	for _, w := range r.windows {
		for name := range w.Counts {
			if strings.HasPrefix(name, "call_ok_") {
				ok = append(ok, name)
			}
		}
	}
	line("\n## What the backend has, and what was tested\n")
	line("Numbers are measured: what the server has confirmed in this run. UNSUPPORTED means that the backend does not have it, so nothing was tested.\n")
	line("| Feature | In the backend | In this run |\n|---|---|---|")
	for _, x := range [][3]string{
		{"Text up to 4,096 characters, with emoji, links and line breaks", "yes", of(talk.Fixed, talk.Text)},
		{"Photo", "yes, encrypted on the phone", of(talk.Photo)},
		{"Video", "yes, encrypted on the phone", of(talk.Video)},
		{"Voice note", "yes, encrypted on the phone", of(talk.Voice)},
		{"Document", "yes, encrypted on the phone", of(talk.Document)},
		{"Link to a GIF", "yes, as a link in the message", of(talk.GIF) + "; nobody opens the link"},
		{"Upload of a GIF as a GIF", "**UNSUPPORTED**", "no. One that moves can only be sent as a document"},
		{"Sticker", "**UNSUPPORTED**", "no. Small pictures without a background, sent as photos: " + strings.TrimPrefix(of(talk.Sticker), "yes: ")},
		{"Reaction: new, changed, taken back", "yes", of(talk.React, talk.Rereact, talk.Unreact)},
		{"Answer with a quote", "yes", done(dueOf + "reply")},
		{"Forward", "yes", done(dueOf + "forward")},
		{"Edit", "yes", of(talk.Edit)},
		{"Delete for everyone", "yes", of(talk.Delete)},
		{"Calls of two people and of groups", "yes", done(slices.Compact(slices.Sorted(slices.Values(ok)))...)},
		{"Typing, online, last seen, blocks", "yes", "yes, as a part of the load; not counted here"},
		{"Several devices of one person", "yes", "no, only in `test/e2e`"},
	} {
		line("| %s | %s | %s |", x[0], x[1], x[2])
	}
}
