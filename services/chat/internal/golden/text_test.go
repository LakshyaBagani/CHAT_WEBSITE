package golden

import (
	"fmt"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// names writes everything in one form that is the same in each run: ids by name,
// and times from the start.
type names struct {
	start time.Time

	mu    sync.Mutex
	ids   map[string]string
	texts map[string]string // ids by name
	last  int
	fuzzy []span
	open  bool // the last span has not ended
}

// span is a time in which something waited for a random time.
type span struct{ from, to int64 }

func newNames(start time.Time) *names {
	return &names{start: start, ids: map[string]string{}, texts: map[string]string{}}
}

// id returns the id with this name, always the same one. Ids of messages have
// version 7.
func (n *names) id(name string) string {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.texts[name] == "" {
		n.last++
		version := 4
		if strings.HasPrefix(name, "msg.") {
			version = 7
		}
		text := fmt.Sprintf("a1b2c3d4-0000-%d000-8000-%012x", version, n.last)
		n.texts[name], n.ids[text] = text, name
	}
	return n.texts[name]
}

var anyID = regexp.MustCompile(`a1b2c3d4-0000-[47]000-8000-[0-9a-f]{12}`)

// replace writes the names of the ids in a text.
func (n *names) replace(text string) string {
	n.mu.Lock()
	defer n.mu.Unlock()
	return anyID.ReplaceAllStringFunc(text, func(id string) string { return n.ids[id] })
}

func (n *names) uuid(raw []byte) string { return n.replace(uuid.UUID(raw).String()) }

// beginFuzzy starts a part in which times depend on a random wait.
func (n *names) beginFuzzy(now time.Time) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.fuzzy, n.open = append(n.fuzzy, span{now.UnixMilli(), 1 << 62}), true
}

func (n *names) endFuzzy(now time.Time) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.fuzzy[len(n.fuzzy)-1].to, n.open = now.UnixMilli(), false
}

func (n *names) isFuzzy() bool { n.mu.Lock(); defer n.mu.Unlock(); return n.open }

// number writes a number, or a time if its name ends with _ms.
func (n *names) number(name string, v int64) string {
	if !strings.HasSuffix(name, "_ms") || v < n.start.UnixMilli() {
		return fmt.Sprint(v)
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	for i, s := range n.fuzzy {
		if v >= s.from && v < s.to {
			return fmt.Sprintf("~%d", i+1)
		}
	}
	return sinceStart(time.Duration(v-n.start.UnixMilli()) * time.Millisecond)
}

func sinceStart(d time.Duration) string {
	if days := d / (24 * time.Hour); days > 0 {
		return fmt.Sprintf("+%dd%.3fs", days, (d % (24 * time.Hour)).Seconds())
	}
	return fmt.Sprintf("+%.3fs", d.Seconds())
}

// text writes a message on one line. prototext changes its form from build to
// build on purpose, so it cannot be compared.
func (n *names) text(m proto.Message) string { return n.message(m.ProtoReflect()) }

func (n *names) message(m protoreflect.Message) string {
	var parts []string
	fields := m.Descriptor().Fields()
	for i := range fields.Len() {
		f := fields.Get(i)
		if !m.Has(f) {
			continue
		}
		v := m.Get(f)
		var text string
		switch {
		case f.IsMap():
			var entries []string
			v.Map().Range(func(k protoreflect.MapKey, v protoreflect.Value) bool {
				entries = append(entries, k.String()+":"+n.value(f.MapValue(), v))
				return true
			})
			slices.Sort(entries)
			text = "<" + strings.Join(entries, " ") + ">"
		case f.IsList():
			var entries []string
			for i := range v.List().Len() {
				entries = append(entries, n.value(f, v.List().Get(i)))
			}
			text = "[" + strings.Join(entries, " ") + "]"
		default:
			text = n.value(f, v)
		}
		parts = append(parts, string(f.Name())+"="+text)
	}
	if u := m.GetUnknown(); len(u) > 0 {
		parts = append(parts, fmt.Sprintf("unknown=%x", []byte(u)))
	}
	return "{" + strings.Join(parts, " ") + "}"
}

func (n *names) value(f protoreflect.FieldDescriptor, v protoreflect.Value) string {
	switch f.Kind() {
	case protoreflect.MessageKind, protoreflect.GroupKind:
		return n.message(v.Message())
	case protoreflect.EnumKind:
		if e := f.Enum().Values().ByNumber(v.Enum()); e != nil {
			return string(e.Name())
		}
		return fmt.Sprint(v.Enum())
	case protoreflect.StringKind:
		text := v.String()
		if uuid.Validate(text) == nil {
			return n.replace(text)
		}
		if len(text) > 80 {
			return fmt.Sprintf("%q... %d bytes%s", text[:20], len(text), n.sum([]byte(text)))
		}
		return fmt.Sprintf("%q", n.replace(text))
	case protoreflect.BytesKind:
		return fmt.Sprintf("%d bytes%s", len(v.Bytes()), n.sum(v.Bytes()))
	case protoreflect.Int64Kind:
		return n.number(string(f.Name()), v.Int())
	}
	return fmt.Sprint(v.Interface())
}
