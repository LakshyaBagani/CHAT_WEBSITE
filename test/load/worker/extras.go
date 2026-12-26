package worker

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"fmt"
	mathrand "math/rand/v2"
	"net/http"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/e2e/app"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/fleet"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/phone"
)

// What people do besides writing, in times a second for 100,000 users.
var habits = []struct {
	name   string
	often  float64
	toggle bool // only the admins of the toggle groups can do it
}{
	{"reconnect", 100, false}, {"profile", 200, false}, {"member", 10, true}, {"block", 5, true}, {"upload", 5, false}, {"download", 10, false},
}

const (
	seldom      = 0.05 // times a second, also for few users
	fewUsers    = 50   // below this, people only write
	fileBytes   = 1_000_000
	extrasLimit = 200 // at the same time
	extraWait   = 30 * time.Second
	keptFiles   = 200
	typingShare = 2  // one in two messages comes with "typing"
	watchShare  = 10 // one in ten opens the chat and looks if the other is online
)

// extras does what is in habits, and what goes with writing.
type extras struct {
	p     *play
	limit chan struct{}
	work  sync.WaitGroup
	file  []byte
	sum   [sha256.Size]byte

	mu      sync.Mutex
	credit  map[string]float64
	turn    map[string]int
	wanted  int                        // uploads that wait for somebody who writes
	ready   map[fleet.User]app.Content // files that go with the next message
	busy    map[fleet.User]bool        // uploading
	files   []string                   // to download
	toggles []int                      // whose admins are in this worker
}

func newExtras(p *play) *extras {
	e := &extras{
		p: p, limit: make(chan struct{}, extrasLimit), credit: map[string]float64{}, turn: map[string]int{},
		ready: map[fleet.User]app.Content{}, busy: map[fleet.User]bool{},
	}
	for i := range p.setup.Shape.Toggle {
		if p.mine(e.admin(i)) != nil {
			e.toggles = append(e.toggles, i)
		}
	}
	return e
}

func (e *extras) admin(toggle int) fleet.User {
	s := e.p.setup.Shape
	return s.Members(s.GroupOf(fleet.ToggleGroup, toggle))[0]
}

func (e *extras) run(ctx context.Context) {
	const step = 100 * time.Millisecond
	every := time.NewTicker(step)
	defer every.Stop()
	shape := e.p.setup.Shape
	watched, toggled := -1, -1
	for {
		select {
		case <-ctx.Done():
			return
		case <-every.C:
		}
		if e.p.track.ended() || e.p.halted() != "" {
			continue
		}
		at := time.Now()
		if k := phone.PairWatch(e.p.start, at); k > watched && e.p.mine(0) != nil {
			watched = k
			e.watch(ctx, e.p.mine(0), 1)
		}
		if k, open := phone.PairToggle(e.p.start, at); k > toggled && e.p.mine(1) != nil {
			toggled = k
			e.p.mine(1).Tell("app.state", map[string]any{"open": open})
		}
		users := e.p.track.Level(at).Users
		if users < fewUsers || shape.Pool == 0 {
			continue
		}
		for _, h := range habits {
			share := 1 / float64(shape.Workers())
			if h.toggle {
				share = float64(len(e.toggles)) / float64(max(shape.Toggle, 1))
			}
			e.mu.Lock()
			e.credit[h.name] += max(h.often*float64(users)/100_000, seldom) * step.Seconds() * share
			n := int(e.credit[h.name])
			e.credit[h.name] -= float64(n)
			e.mu.Unlock()
			for range n {
				e.do(ctx, h.name)
			}
		}
	}
}

// start runs something in the background. It is false if too much is running
// already.
func (e *extras) start(ctx context.Context, name string, do func(ctx context.Context) error) bool {
	select {
	case e.limit <- struct{}{}:
	default:
		e.p.world.Stats.Count(time.Now(), "extras_skipped", 1)
		return false
	}
	e.work.Go(func() {
		defer func() { <-e.limit }()
		ctx, cancel := context.WithTimeout(ctx, extraWait)
		defer cancel()
		began := time.Now()
		if err := do(ctx); err != nil {
			if ctx.Err() == nil || time.Since(began) >= extraWait {
				e.p.world.Stats.Count(began, name+"_failed", 1)
				e.p.world.Stats.Count(began, name+"_failed_"+phone.Reason(err), 1)
			}
			return
		}
		e.p.world.Stats.Time(name, began, time.Now())
	})
	return true
}

// anybody is an online user of this worker who holds no calls.
func (e *extras) anybody() *phone.Phone {
	n := int(e.p.opened.Load())
	if n == 0 {
		return nil
	}
	i := mathrand.IntN(n)
	if int(e.p.users[i]) < e.p.setup.Shape.Callers() {
		return nil
	}
	return e.p.phones[i]
}

func (e *extras) do(ctx context.Context, name string) {
	who := e.anybody()
	if who == nil && name != "member" && name != "block" {
		return
	}
	w, shape := e.p.world, e.p.setup.Shape
	switch name {
	case "reconnect":
		who.Cut()
		w.Stats.Count(time.Now(), "reconnects", 1)
	case "profile":
		a, b := fleet.User(mathrand.IntN(shape.Users)), fleet.User(mathrand.IntN(shape.Users))
		e.start(ctx, name, func(ctx context.Context) error {
			return who.Do(ctx, http.MethodGet, "/v1/users?ids="+w.UserID(a)+","+w.UserID(b), nil, nil)
		})
	case "member", "block":
		if len(e.toggles) == 0 {
			return
		}
		e.mu.Lock()
		n := e.turn[name]
		e.turn[name]++
		e.mu.Unlock()
		i := e.toggles[n%len(e.toggles)]
		on := n/len(e.toggles)%2 == 0
		e.start(ctx, name, func(ctx context.Context) error { return e.toggle(ctx, name, i, on) })
	case "upload":
		e.mu.Lock()
		e.wanted++
		e.mu.Unlock()
	case "download":
		e.mu.Lock()
		var file string
		if len(e.files) > 0 {
			file = e.files[mathrand.IntN(len(e.files))]
		}
		e.mu.Unlock()
		if file != "" {
			e.start(ctx, name, func(ctx context.Context) error { return who.Download(ctx, file, fileBytes) })
		}
	}
}

// toggle adds a spare account to a group and removes it, or blocks it and
// unblocks it. Nobody writes to these accounts.
func (e *extras) toggle(ctx context.Context, what string, i int, on bool) error {
	w, shape := e.p.world, e.p.setup.Shape
	admin, spare := e.p.mine(e.admin(i)), w.UserID(shape.Fixture(i))
	group := "/v1/groups/" + w.GroupID(shape.GroupOf(fleet.ToggleGroup, i)) + "/members"
	switch {
	case what == "member" && on:
		return admin.Do(ctx, http.MethodPost, group, map[string]any{"user_ids": []string{spare}}, nil)
	case what == "member":
		return admin.Do(ctx, http.MethodDelete, group+"/"+spare, nil, nil)
	case on:
		return admin.Do(ctx, http.MethodPut, "/v1/blocks/"+spare, nil, nil)
	default:
		return admin.Do(ctx, http.MethodDelete, "/v1/blocks/"+spare, nil, nil)
	}
}

func (e *extras) watch(ctx context.Context, who *phone.Phone, other fleet.User) {
	chat := app.Direct(e.p.world.UserID(other))
	e.start(ctx, phone.Watch, func(ctx context.Context) error {
		_, err := who.Request(ctx, "presence.watch", map[string]any{"chat": chat})
		return err
	})
}

// content is what a message holds: a file that its sender has uploaded, or
// text.
func (e *extras) content(from *phone.Phone, m fleet.Message) app.Content {
	e.mu.Lock()
	defer e.mu.Unlock()
	if file, ok := e.ready[from.User]; ok {
		delete(e.ready, from.User)
		e.p.world.Stats.Count(time.Now(), "files_sent", 1)
		return file
	}
	return app.Say(phone.Words(m.Bytes))
}

// written does what comes with a message.
func (e *extras) written(ctx context.Context, from *phone.Phone, m fleet.Message) {
	chat := app.Direct(e.p.world.UserID(m.To))
	if m.Group >= 0 {
		chat = app.Group(e.p.world.GroupID(m.Group))
	}
	if mathrand.IntN(typingShare) == 0 {
		from.Tell("typing", map[string]any{"chat": chat, "kind": "text"})
	}
	if m.Group < 0 && from.User > 1 && mathrand.IntN(watchShare) == 0 {
		e.watch(ctx, from, m.To)
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if _, has := e.ready[from.User]; e.wanted == 0 || has || e.busy[from.User] || from.User < 2 {
		return
	}
	if e.file == nil {
		e.file = make([]byte, fileBytes)
		_, _ = rand.Read(e.file) // never fails
		e.sum = sha256.Sum256(e.file)
	}
	started := e.start(ctx, "upload", func(ctx context.Context) error {
		id, err := from.Upload(ctx, uuid.New(), "document", e.file)
		e.mu.Lock()
		defer e.mu.Unlock()
		delete(e.busy, from.User)
		if err != nil {
			return fmt.Errorf("upload: %w", err)
		}
		if e.files = append(e.files, id); len(e.files) > keptFiles {
			e.files = e.files[1:]
		}
		e.ready[from.User] = app.Content{Media: &app.Media{
			FileID: id, Kind: "document", Key: e.sum[:], SHA256: e.sum[:], SizeBytes: fileBytes,
			MimeType: "application/octet-stream", FileName: "file", Preview: e.file[:500],
		}}
		return nil
	})
	if started { // the upload waits for mu before it changes anything
		e.wanted--
		e.busy[from.User] = true
	}
}
