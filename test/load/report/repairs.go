package report

import (
	"cmp"
	"errors"
	"fmt"
	"io/fs"
	"math"
	"path/filepath"
	"slices"
	"strings"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/control"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/repair"
)

const mostRepairLines = 60

// repairEvent is a line of the file about repairs.
type repairEvent struct {
	repair.Event
	// Operator is who carries out the orders: ssm, command (a shell command on this
	// computer) or fake. Only the first is AWS.
	Operator string `json:"operator"`
}

// order is one of a case.
type order struct {
	at     float64
	what   repair.Document
	token  string
	result *repair.Result
	after  float64 // seconds until the last word about it
}

// broken is one case from its first line to its last.
type broken struct {
	repair.Case
	noticed float64
	orders  []order
	well    float64 // when it was well again, or not a number
	lost    string  // why it was given up
}

func missingFile(err error) bool { return errors.Is(err, fs.ErrNotExist) }

// repairs reads what was repaired. Without the file nothing was.
func (r *Report) repairs(run string) {
	list, err := lines[repairEvent](filepath.Join(run, control.RepairsFile))
	if err != nil && !missingFile(err) {
		r.miss("What was repaired is not complete", err)
	}
	r.repaired = list
}

// isWell and isLost know the lines that end a case.
func isWell(what string) bool {
	return strings.Contains(what, "may grow again") || strings.Contains(what, "well again") && !strings.Contains(what, "not ")
}

func isLost(what string) bool { return strings.Contains(what, "given up") }

// broken puts the lines of each case together.
func (r *Report) broken() []*broken {
	var all []*broken
	open := func(t repair.Target) *broken {
		for _, b := range slices.Backward(all) {
			if b.Target == t && math.IsNaN(b.well) && b.lost == "" {
				return b
			}
		}
		return nil
	}
	for _, e := range r.repaired {
		var b *broken
		if e.Case != nil {
			if b = open(e.Case.Target); b == nil && !isWell(e.What) && !isLost(e.What) {
				b = &broken{Case: *e.Case, noticed: e.Elapsed, well: math.NaN()}
				all = append(all, b)
			}
		}
		if e.Order != nil {
			if b == nil {
				b = open(e.Order.Target)
			}
			if b != nil && !slices.ContainsFunc(b.orders, func(o order) bool { return o.token == e.Order.Token }) {
				b.orders = append(b.orders, order{at: e.Elapsed, what: e.Order.Document, token: e.Order.Token})
			}
		}
		if e.Result != nil {
			for _, x := range all {
				for i := range x.orders {
					if o := &x.orders[i]; o.token == e.Result.Token {
						o.result, o.after = e.Result, e.Elapsed-o.at
					}
				}
			}
		}
		if !isWell(e.What) && !isLost(e.What) {
			continue
		}
		for _, x := range all { // a line without a case is about all of them
			if !math.IsNaN(x.well) || x.lost != "" || b != nil && x != b {
				continue
			}
			if isWell(e.What) {
				x.well = e.Elapsed
			} else {
				x.lost = cmp.Or(e.Why, e.What)
			}
		}
	}
	return all
}

// operator says who has carried out the orders, and what that proves.
func (r *Report) operator() string {
	var names []string
	for _, e := range r.repaired {
		if e.Operator != "" && !slices.Contains(names, e.Operator) {
			names = append(names, e.Operator)
		}
	}
	switch {
	case len(names) == 1 && names[0] == "ssm":
		return "The orders went to the machines over AWS Systems Manager."
	case len(names) == 1 && names[0] == "command":
		return "**The orders were carried out by a shell command on this computer. This is no test of AWS.**"
	case len(names) == 1 && names[0] == "fake":
		return "**The orders went to a fake that only answers. Nothing was started again, and this is no test of AWS.**"
	default:
		return "**It is not written down who has carried out the orders, so this is no test of AWS.**"
	}
}

func (r *Report) repairTable(line func(string, ...any)) {
	if len(r.repaired) == 0 {
		if r.searched() {
			line("\n## Repairs\n\nNothing was repaired in this run.")
		}
		return
	}
	line("\n## Repairs\n")
	line("%s Times are measured, since the start of the traffic. Well again means that all goals were met and all servers answered for two minutes. Overload is never repaired: there only less load helps.\n", r.operator())
	line("| What was wrong | Why | Since | Ordered | What came back | Well again after | Did the run go on? |\n|---|---|---:|---|---|---:|---|")
	for _, b := range r.broken() {
		since := b.Since.Seconds()
		if since <= 0 {
			since = b.noticed
		}
		ordered, came := "nothing", "–"
		if len(b.orders) > 0 {
			var a, c []string
			for _, o := range b.orders {
				a = append(a, fmt.Sprintf("%s, after %s", o.what, clock(o.at)))
				c = append(c, o.answer())
			}
			ordered, came = strings.Join(a, "; "), strings.Join(c, "; ")
		}
		well := "it was not"
		if !math.IsNaN(b.well) {
			well = lasted(b.well - since)
		}
		line("| %s (%s) | %s | %s | %s | %s | %s | %s |", cell(targetName(b.Target)), b.Kind, cell(b.Why), clock(since), ordered, cell(came), well, cell(r.wentOn(b)))
	}
	line("\nAll steps, in order:\n")
	for i, e := range r.repaired {
		if i == mostRepairLines {
			line("- … and more: see `%s`", control.RepairsFile)
			break
		}
		text := e.What
		if e.Why != "" && e.Result == nil { // what a machine has printed stays in the file
			text += ": " + e.Why
		}
		line("- after %s, %s", clock(e.Elapsed), strings.ReplaceAll(text, "\n", " "))
	}
}

func targetName(t repair.Target) string {
	switch {
	case t.Host == "":
		return cmp.Or(t.Service, "no single program")
	case t.Service == "":
		return t.Host
	}
	return t.Service + " on " + t.Host
}

func (o order) answer() string {
	if o.result == nil {
		return "no answer"
	}
	text := string(o.result.Status)
	if o.after > 0 {
		text += " after " + lasted(o.after)
	}
	return text
}

// wentOn says what the run did after a case.
func (r *Report) wentOn(b *broken) string {
	if b.lost != "" {
		return "no more growth: " + b.lost
	}
	if math.IsNaN(b.well) {
		return "no: it was not well again until the end"
	}
	n := 0
	for _, s := range r.Result.Stages {
		if s.From >= b.well {
			n++
		}
	}
	if n == 0 {
		return "no: there was no stage after it"
	}
	return fmt.Sprintf("yes, with %d more stages", n)
}
