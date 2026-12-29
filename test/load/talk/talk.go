// Package talk decides what people say and do in a run that imitates a day: how
// long a message is, which one holds a file, answers or forwards another one, who
// reacts to it and when. All of it follows from the seed, so a run can be
// repeated. The shares are our own assumptions, and nobody has measured them at a
// messenger.
package talk

import "time"

// Algorithm names how everything is drawn. Whoever changes that changes the name.
const Algorithm = "splitmix64-1"

// Family is what a message holds, or what an action does. The numbers are in the
// evidence, so they never change.
type Family uint8

// The families.
const (
	Fixed    Family = iota // the text of a run that does not imitate a day
	Text                   // of one of the classes of the profile
	Photo                  // a file
	Video                  // a file
	Voice                  // a file
	Document               // a file
	Sticker                // a small picture without a background, sent as a photo: the backend has no stickers
	GIF                    // a link to GIPHY, as the app sends it; nobody opens it
	// From here on they are actions. They are sent like messages and have an id, but
	// they are never counted as original messages.
	React   // the first reaction of a person to a message
	Rereact // another emoji
	Unreact // none any more
	Edit
	Delete
	families
)

var names = [families]string{"fixed", "text", "photo", "video", "voice", "document", "sticker", "gif", "react", "rereact", "unreact", "edit", "delete"}

// Families lists all of them.
func Families() []Family {
	list := make([]Family, families)
	for i := range list {
		list[i] = Family(i)
	}
	return list
}

func (f Family) String() string {
	if f < families {
		return names[f]
	}
	return "unknown"
}

// Action reports whether it is no original message.
func (f Family) Action() bool { return f >= React }

// Mark is what a planned message says about itself in the evidence, in Extra.
func Mark(f Family, bytes int) int64 { return int64(bytes)<<8 | int64(f) }

// Unmark is the opposite of Mark.
func Unmark(x int64) (f Family, bytes int) { return Family(x & 0xff), int(x >> 8) }

// Profile is the whole mix. It does not change in a run, which keeps it in
// workload.json.
type Profile struct {
	Version   string  `json:"version"`
	Algorithm string  `json:"algorithm"`
	Seed      uint64  `json:"seed"`
	Texts     []Class `json:"texts"`
	Emoji     float64 `json:"emoji"`   // share of the texts that have one
	Reply     float64 `json:"reply"`   // share of the original messages
	Forward   float64 `json:"forward"` // the same
	React     float64 `json:"react"`   // first reactions for each original message; with the other two, 5 for 100
	Rereact   float64 `json:"rereact"` // share of those who have reacted
	Unreact   float64 `json:"unreact"` // the same
	Edit      float64 `json:"edit"`    // for each original message
	Delete    float64 `json:"delete"`  // the same
	Read      float64 `json:"read"`    // share of the copies that are read in the run
	Typing    float64 `json:"typing"`  // share of the messages before which somebody types
	Files     []Kind  `json:"files"`   // that are uploaded, and the links to GIPHY
}

// Class is a length of texts, in bytes of UTF-8. Both ends are in it.
type Class struct {
	Name  string  `json:"name"`
	Share float64 `json:"share"`
	Least int     `json:"least"`
	Most  int     `json:"most"`
}

// Kind is a part of the files.
type Kind struct {
	Family  Family   `json:"family"`
	Share   float64  `json:"share"`
	Formats []Format `json:"formats"`
}

// Format is a part of a kind.
type Format struct {
	Name  string  `json:"name"` // one of mediafile
	Share float64 `json:"share"`
	Least int     `json:"least"` // bytes
	Most  int     `json:"most"`
}

// Item is what an original message holds, if it is no file.
type Item struct {
	Class   string
	Bytes   int
	Emoji   bool
	Reply   bool
	Forward bool
}

// Reaction is what one person does with a message that has arrived.
type Reaction struct {
	By    int           // which of the people who have got it
	After time.Duration // since it has arrived
	Emoji string
	Then  Family // Rereact, Unreact, or 0 for nothing more
	Later time.Duration
	Other string // the emoji of Rereact
}
