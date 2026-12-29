package fake

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"io"
	"net/http"
	"slices"
	"strconv"
	"time"

	"github.com/google/uuid"
)

// The limits of the media service.
const partSize = 8 << 20

var kindSizes = map[string]int64{"photo": 16 << 20, "video": 100 << 20, "voice": 16 << 20, "document": 2 << 30, "avatar": 2 << 20}

// StorageFaults say how the storage misbehaves. Each number n means "one file in
// n", or one download; 0 means never.
type StorageFaults struct {
	Refuse int           // files whose parts are never taken
	Lose   int           // files for which the first answer to each step of the upload is lost, after it was done
	Short  int           // files that lose their end in the storage
	Spoil  int           // files in which a byte changes in the storage
	Cut    int           // downloads that break off in the middle
	Gone   int           // downloads of files that are no longer there
	Slow   time.Duration // before each answer to an upload or a download
}

// StoredFile is a file that somebody has begun to upload.
type StoredFile struct {
	ID, Owner, Kind string
	Size            int64
	Ready           bool
	SHA256          [sha256.Size]byte // once it is ready
}

type file struct {
	StoredFile

	key            string
	parts          [][]byte
	data           []byte
	refuse, lose   bool
	short, spoiled bool
	lost           map[string]bool // steps whose first answer was lost
}

// link is what a signed address allows.
type link struct {
	file *file
	part int // from 1, or 0 for a download
}

// storage is the media service with its bucket. mu of the backend guards it.
type storage struct {
	files  map[string]*file
	order  []*file
	keys   map[string]*file // owner and idempotency key
	links  map[string]link
	faults StorageFaults
}

func newStorage() storage {
	return storage{files: map[string]*file{}, keys: map[string]*file{}, links: map[string]link{}}
}

type private func(pattern string, f func(u *user, w http.ResponseWriter, r *http.Request, in map[string]any))

func (b *Backend) serveFiles(mux *http.ServeMux, private private) {
	private("POST /v1/media", b.newFile)
	private("GET /v1/media/{id}/parts", b.partsOf)
	private("POST /v1/media/{id}/parts", b.partLinks)
	private("POST /v1/media/{id}/complete", b.complete)
	private("GET /v1/media/{id}/download", b.downloadLink)
	mux.HandleFunc("PUT /s3/{link}", b.store)
	mux.HandleFunc("GET /s3/{link}", b.fetch)
}

// BreakStorage sets the faults of the storage from now on. A file keeps what was
// drawn for it when its upload began.
func (b *Backend) BreakStorage(f StorageFaults) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.storage.faults = f
}

// Files are all files, in the order in which their uploads began.
func (b *Backend) Files() []StoredFile {
	b.mu.Lock()
	defer b.mu.Unlock()
	all := make([]StoredFile, len(b.storage.order))
	for i, f := range b.storage.order {
		all[i] = f.StoredFile
	}
	return all
}

func (b *Backend) newFile(u *user, w http.ResponseWriter, r *http.Request, in map[string]any) {
	key, err := uuid.Parse(r.Header.Get("Idempotency-Key"))
	kind, _ := in["kind"].(string)
	size, _ := in["size_bytes"].(float64)
	limit := kindSizes[kind]
	switch {
	case err != nil, limit == 0, size < 1:
		refuse(w, 400, "invalid")
		return
	case int64(size) > limit:
		refuse(w, 400, "too_large")
		return
	}
	b.mu.Lock()
	s := &b.storage
	f := s.keys[u.id+key.String()]
	if f == nil {
		f = &file{StoredFile: StoredFile{ID: uuid.NewString(), Owner: u.id, Kind: kind, Size: int64(size)}, lost: map[string]bool{}}
		f.parts = make([][]byte, (f.Size+partSize-1)/partSize)
		f.refuse, f.lose = b.turn("refuse", s.faults.Refuse), b.turn("lose-file", s.faults.Lose)
		f.short, f.spoiled = b.turn("short", s.faults.Short), b.turn("spoil", s.faults.Spoil)
		s.files[f.ID], s.keys[u.id+key.String()], s.order = f, f, append(s.order, f)
	}
	lost := f.loses("create")
	b.mu.Unlock()
	reply(w, lost, 201, map[string]any{"file_id": f.ID, "part_size": partSize, "part_count": len(f.parts)})
}

// loses is true for the first answer to a step, for some files. It needs mu.
func (f *file) loses(step string) bool {
	first := f.lose && !f.lost[step]
	f.lost[step] = true
	return first
}

// reply answers, or cuts the connection if the answer gets lost.
func reply(w http.ResponseWriter, lost bool, status int, body any) {
	if lost {
		panic(http.ErrAbortHandler)
	}
	answer(w, status, body)
}

// own finds a file of the user, or answers that there is none. It needs mu.
func (b *Backend) own(u *user, w http.ResponseWriter, r *http.Request) *file {
	f := b.storage.files[r.PathValue("id")]
	if f == nil || f.Owner != u.id {
		refuse(w, 404, "not_found")
		return nil
	}
	return f
}

func (b *Backend) partsOf(u *user, w http.ResponseWriter, r *http.Request, _ map[string]any) {
	b.mu.Lock()
	defer b.mu.Unlock()
	f := b.own(u, w, r)
	if f == nil {
		return
	}
	state, uploaded := "uploading", []int{}
	if f.Ready {
		state = "ready"
	}
	for i, p := range f.parts {
		if p != nil || f.Ready {
			uploaded = append(uploaded, i+1)
		}
	}
	answer(w, 200, map[string]any{"state": state, "uploaded": uploaded})
}

func (b *Backend) partLinks(u *user, w http.ResponseWriter, r *http.Request, in map[string]any) {
	b.mu.Lock()
	defer b.mu.Unlock()
	f := b.own(u, w, r)
	if f == nil {
		return
	}
	numbers, _ := in["parts"].([]any)
	if len(numbers) == 0 || len(numbers) > 20 {
		refuse(w, 400, "invalid")
		return
	}
	if f.Ready {
		refuse(w, 409, "conflict")
		return
	}
	var urls []map[string]any
	for _, x := range numbers {
		n, _ := x.(float64)
		if n < 1 || int(n) > len(f.parts) {
			refuse(w, 400, "invalid")
			return
		}
		urls = append(urls, map[string]any{"part": int(n), "url": b.sign(link{f, int(n)}), "size_bytes": f.sizeOf(int(n))})
	}
	answer(w, 200, map[string]any{"urls": urls})
}

func (f *file) sizeOf(part int) int64 { return min(partSize, f.Size-int64(part-1)*partSize) }

// sign needs mu.
func (b *Backend) sign(l link) string {
	id := uuid.NewString()
	b.storage.links[id] = l
	return b.URL + "/s3/" + id
}

func (b *Backend) complete(u *user, w http.ResponseWriter, r *http.Request, _ map[string]any) {
	b.mu.Lock()
	f := b.own(u, w, r)
	if f == nil {
		b.mu.Unlock()
		return
	}
	var missing []int
	for i, p := range f.parts {
		if p == nil && !f.Ready {
			missing = append(missing, i+1)
		}
	}
	if len(missing) > 0 {
		b.mu.Unlock()
		answer(w, 409, map[string]any{"error": map[string]any{"code": "parts_missing", "missing": missing}})
		return
	}
	if !f.Ready {
		f.data, f.Ready = slices.Concat(f.parts...), true
		f.SHA256 = sha256.Sum256(f.data)
		clear(f.parts) // their number stays
		if f.short {
			f.data = f.data[:len(f.data)*2/3]
		}
		if f.spoiled {
			f.data[len(f.data)/2] ^= 1
		}
	}
	lost := f.loses("complete")
	b.mu.Unlock()
	reply(w, lost, 200, map[string]any{"state": "ready"})
}

func (b *Backend) downloadLink(_ *user, w http.ResponseWriter, r *http.Request, _ map[string]any) {
	b.mu.Lock()
	defer b.mu.Unlock()
	f := b.storage.files[r.PathValue("id")]
	if f == nil || !f.Ready || b.turn("gone", b.storage.faults.Gone) {
		refuse(w, 410, "gone")
		return
	}
	answer(w, 200, map[string]any{"url": b.sign(link{file: f}), "size_bytes": f.Size, "expires_at_ms": time.Now().Add(15 * time.Minute).UnixMilli()})
}

// allowed finds what a signed address is for. It is false if the address is wrong.
func (b *Backend) allowed(w http.ResponseWriter, r *http.Request) (link, bool) {
	b.mu.Lock()
	l, ok := b.storage.links[r.PathValue("link")]
	b.requests[r.Method+" storage"]++
	b.mu.Unlock()
	if ok = ok && (l.part > 0) == (r.Method == http.MethodPut); !ok {
		w.WriteHeader(http.StatusForbidden)
		return link{}, false
	}
	return l, true
}

// slow waits as long as the storage needs, and is false if the client has gone. The
// server notices that only when the whole request was read.
func (b *Backend) slow(r *http.Request) bool {
	b.mu.Lock()
	wait := time.NewTimer(b.storage.faults.Slow)
	b.mu.Unlock()
	defer wait.Stop()
	select {
	case <-r.Context().Done():
		return false
	case <-wait.C:
		return true
	}
}

func (b *Backend) store(w http.ResponseWriter, r *http.Request) {
	l, ok := b.allowed(w, r)
	if !ok {
		return
	}
	if l.file.refuse {
		_, _ = io.Copy(io.Discard, r.Body)
		b.slow(r)
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	size := l.file.sizeOf(l.part)
	if r.ContentLength != size { // it is a part of the signature
		w.WriteHeader(http.StatusForbidden)
		return
	}
	body := make([]byte, size)
	if _, err := io.ReadFull(r.Body, body); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	if !b.slow(r) {
		return
	}
	b.mu.Lock()
	if !l.file.Ready {
		l.file.parts[l.part-1] = body
	}
	lost := l.file.loses("part " + strconv.Itoa(l.part))
	b.mu.Unlock()
	if lost {
		panic(http.ErrAbortHandler)
	}
}

func (b *Backend) fetch(w http.ResponseWriter, r *http.Request) {
	l, ok := b.allowed(w, r)
	if !ok {
		return
	}
	if !b.slow(r) {
		return
	}
	b.mu.Lock()
	data := l.file.data // never changes once it is ready
	cut := b.turn("cut", b.storage.faults.Cut)
	b.mu.Unlock()
	w.Header().Set("Content-Length", strconv.Itoa(len(data)))
	if cut {
		data = data[:len(data)/2]
	}
	if _, err := io.Copy(w, bytes.NewReader(data)); err != nil && !errors.Is(err, http.ErrContentLength) || cut {
		panic(http.ErrAbortHandler)
	}
}
