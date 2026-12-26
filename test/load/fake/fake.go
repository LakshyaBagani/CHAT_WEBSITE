// Package fake is a chat backend in one process, for the tests of the load
// tool. It keeps the contracts in docs/contracts as far as the tool uses them.
// It can also be told to break them, because a tool that has never seen a lost
// message proves nothing.
package fake

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
)

// Faults say how the backend misbehaves. Each number n means "one in n"; 0
// means never.
type Faults struct {
	Lose     int           // copies that never arrive, although the message is confirmed
	Double   int           // copies that are in the log twice, as different entries
	Misroute int           // copies that go to somebody else
	Invent   int           // messages that nobody has written
	Hold     int           // copies that arrive only after HoldFor, behind later ones
	HoldFor  time.Duration //
	Mute     int           // messages that are saved, but the first answer is lost
	Refuse   int           // messages that are refused for good
	Slow     time.Duration // before each answer
	Renew    time.Duration // before the answer with new tokens, when the old ones have already ended
	Silent   bool          // nothing new is pushed: it comes only at the next connection
	DeadSFU  bool          // group calls get no media
}

// Backend is the fake. Close stops it.
type Backend struct {
	URL string // of the gateway and of the admin pages
	ICE []any  // the TURN servers that calls are told; set it before the first call

	server *httptest.Server

	mu       sync.Mutex
	faults   Faults
	counts   map[string]int
	codes    map[string]string // phone number to code
	pending  map[string]string // challenge to phone number
	users    map[string]*user
	tokens   map[string]*user  // access and refresh tokens
	numbers  map[string]string // phone number to user
	groups   map[string][]string
	created  map[string]string // idempotency key to group
	files    map[string][]byte
	calls    map[string]*call
	lastSave int64
	life     time.Duration // of access tokens
	closed   bool
	requests map[string]int
}

type user struct {
	id, device string
	refresh    string
	log        []entry
	seq        int64
	acked      int64
	conn       *conn
	last       map[string]string // chat to the last message of this device
	saved      map[string]int64  // own messages to their time
	blocked    map[string]bool
}

type entry map[string]any

type call struct {
	id             string
	caller, callee string
	group          string
}

// New starts a backend.
func New() *Backend {
	b := &Backend{
		counts: map[string]int{}, codes: map[string]string{}, pending: map[string]string{}, users: map[string]*user{},
		tokens: map[string]*user{}, numbers: map[string]string{}, groups: map[string][]string{}, created: map[string]string{},
		files: map[string][]byte{}, calls: map[string]*call{}, life: 10 * time.Minute, requests: map[string]int{},
	}
	mux := http.NewServeMux()
	open := func(pattern string, f func(w http.ResponseWriter, r *http.Request, in map[string]any)) {
		mux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
			in := map[string]any{}
			if r.Method != http.MethodGet && r.ContentLength != 0 {
				if json.NewDecoder(r.Body).Decode(&in) != nil {
					refuse(w, 400, "invalid")
					return
				}
			}
			b.mu.Lock()
			b.requests[pattern]++
			b.mu.Unlock()
			f(w, r, in)
		})
	}
	private := func(pattern string, f func(u *user, w http.ResponseWriter, r *http.Request, in map[string]any)) {
		open(pattern, func(w http.ResponseWriter, r *http.Request, in map[string]any) {
			u := b.user(r)
			if u == nil {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			f(u, w, r, in)
		})
	}
	open("POST /v1/auth/otp", b.otp)
	open("GET /dev/otp", b.code)
	open("POST /v1/auth/verify", b.verify)
	open("POST /v1/auth/refresh", b.refresh)
	private("GET /v1/users", func(_ *user, w http.ResponseWriter, r *http.Request, _ map[string]any) {
		var profiles []map[string]any
		for id := range strings.SplitSeq(r.URL.Query().Get("ids"), ",") {
			profiles = append(profiles, map[string]any{"user_id": id})
		}
		answer(w, 200, map[string]any{"profiles": profiles})
	})
	private("PUT /v1/push/token", nothing)
	private("PUT /v1/blocks/{id}", func(u *user, w http.ResponseWriter, r *http.Request, _ map[string]any) {
		b.mu.Lock()
		defer b.mu.Unlock()
		u.blocked[r.PathValue("id")] = true
		w.WriteHeader(204)
	})
	private("DELETE /v1/blocks/{id}", nothing)
	private("POST /v1/groups", b.newGroup)
	private("POST /v1/groups/{id}/members", func(_ *user, w http.ResponseWriter, r *http.Request, _ map[string]any) {
		answer(w, 200, map[string]any{"group_id": r.PathValue("id")})
	})
	private("DELETE /v1/groups/{id}/members/{user}", nothing)
	private("POST /v1/media", func(_ *user, w http.ResponseWriter, _ *http.Request, _ map[string]any) {
		answer(w, 201, map[string]any{"file_id": uuid.NewString(), "part_size": 8 << 20, "part_count": 1})
	})
	private("POST /v1/media/{id}/parts", func(_ *user, w http.ResponseWriter, r *http.Request, _ map[string]any) {
		answer(w, 200, map[string]any{"urls": []map[string]any{{"part": 1, "url": b.URL + "/s3/" + r.PathValue("id")}}})
	})
	private("POST /v1/media/{id}/complete", func(_ *user, w http.ResponseWriter, _ *http.Request, _ map[string]any) {
		answer(w, 200, map[string]any{"state": "ready"})
	})
	private("GET /v1/media/{id}/download", func(_ *user, w http.ResponseWriter, r *http.Request, _ map[string]any) {
		answer(w, 200, map[string]any{"url": b.URL + "/s3/" + r.PathValue("id")})
	})
	mux.HandleFunc("PUT /s3/{id}", b.store)
	mux.HandleFunc("GET /s3/{id}", b.fetch)
	mux.HandleFunc("GET /v1/ws", b.socket)
	b.server = httptest.NewServer(mux)
	b.URL = b.server.URL
	return b
}

// Close cuts all connections and stops.
func (b *Backend) Close() {
	b.mu.Lock()
	b.closed = true
	b.mu.Unlock()
	b.CutAll()
	b.server.CloseClientConnections()
	b.server.Close()
}

// Break sets the faults from now on.
func (b *Backend) Break(f Faults) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.faults = f
}

// Life sets how long new access tokens last.
func (b *Backend) Life(d time.Duration) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.life = d
}

// Requests is how often each path was called, and how often each kind of frame
// came.
func (b *Backend) Requests() map[string]int {
	b.mu.Lock()
	defer b.mu.Unlock()
	all := map[string]int{}
	for k, v := range b.requests {
		all[k] = v
	}
	return all
}

// Connected is how many users are online.
func (b *Backend) Connected() (n int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, u := range b.users {
		if u.conn != nil {
			n++
		}
	}
	return n
}

// turn is true for one call in n. It needs mu.
func (b *Backend) turn(what string, n int) bool {
	if n <= 0 {
		return false
	}
	b.counts[what]++
	return b.counts[what]%n == 0
}

func answer(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

func refuse(w http.ResponseWriter, status int, code string) {
	answer(w, status, map[string]any{"error": map[string]any{"code": code}})
}

func nothing(_ *user, w http.ResponseWriter, _ *http.Request, _ map[string]any) { w.WriteHeader(204) }

func (b *Backend) user(r *http.Request) *user {
	token, _ := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	b.mu.Lock()
	defer b.mu.Unlock()
	if strings.HasPrefix(token, "r.") {
		return nil
	}
	return b.tokens[token]
}

func (b *Backend) otp(w http.ResponseWriter, _ *http.Request, in map[string]any) {
	b.mu.Lock()
	defer b.mu.Unlock()
	number, _ := in["phone"].(string)
	challenge := uuid.NewString()
	b.codes[number], b.pending[challenge] = fmt.Sprintf("%06d", len(b.pending)+100000), number
	answer(w, 202, map[string]any{"challenge_id": challenge})
}

func (b *Backend) code(w http.ResponseWriter, r *http.Request, _ map[string]any) {
	b.mu.Lock()
	defer b.mu.Unlock()
	answer(w, 200, map[string]any{"code": b.codes[r.URL.Query().Get("phone")]})
}

func (b *Backend) verify(w http.ResponseWriter, _ *http.Request, in map[string]any) {
	b.mu.Lock()
	defer b.mu.Unlock()
	challenge, _ := in["challenge_id"].(string)
	number := b.pending[challenge]
	if number == "" || in["code"] != b.codes[number] {
		refuse(w, 400, "wrong_code")
		return
	}
	id := b.numbers[number]
	if id == "" {
		id = uuid.NewString()
		b.numbers[number] = id
		b.users[id] = &user{id: id, last: map[string]string{}, saved: map[string]int64{}, blocked: map[string]bool{}}
	}
	u := b.users[id]
	u.device = uuid.NewString()
	answer(w, 200, b.session(u))
}

// session needs mu.
func (b *Backend) session(u *user) map[string]any {
	access := "a." + uuid.NewString()
	u.refresh = "r." + uuid.NewString()
	b.tokens[access], b.tokens[u.refresh] = u, u
	return map[string]any{
		"user_id": u.id, "device_id": u.device, "access_token": access, "refresh_token": u.refresh,
		"access_expires_at_ms": time.Now().Add(b.life).UnixMilli(),
	}
}

func (b *Backend) refresh(w http.ResponseWriter, _ *http.Request, in map[string]any) {
	b.mu.Lock()
	token, _ := in["refresh_token"].(string)
	u, wait := b.tokens[token], b.faults.Renew
	if u == nil || u.refresh != token {
		b.mu.Unlock()
		refuse(w, 401, "session_ended")
		return
	}
	body := b.session(u)
	b.mu.Unlock()
	time.Sleep(wait)
	answer(w, 200, body)
}

func (b *Backend) newGroup(u *user, w http.ResponseWriter, r *http.Request, in map[string]any) {
	b.mu.Lock()
	defer b.mu.Unlock()
	key := r.Header.Get("Idempotency-Key")
	if key == "" {
		refuse(w, 400, "invalid")
		return
	}
	id := b.created[key]
	if id == "" {
		id = uuid.NewString()
		members := []string{u.id}
		list, _ := in["member_ids"].([]any)
		for _, m := range list {
			member, _ := m.(string)
			if b.users[member] == nil {
				refuse(w, 400, "unknown_user")
				return
			}
			members = append(members, member)
		}
		b.created[key], b.groups[id] = id, members
	}
	answer(w, 201, map[string]any{"group_id": id, "member_count": len(b.groups[id])})
}

func (b *Backend) store(w http.ResponseWriter, r *http.Request) {
	body := make([]byte, 0, 1<<20)
	for {
		if len(body) == cap(body) {
			body = append(body, 0)[:len(body)]
		}
		n, err := r.Body.Read(body[len(body):cap(body)])
		if body = body[:len(body)+n]; err != nil {
			break
		}
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.files[r.PathValue("id")] = body
}

func (b *Backend) fetch(w http.ResponseWriter, r *http.Request) {
	b.mu.Lock()
	body, ok := b.files[r.PathValue("id")]
	b.mu.Unlock()
	if !ok {
		w.WriteHeader(404)
		return
	}
	_, _ = w.Write(body)
}
