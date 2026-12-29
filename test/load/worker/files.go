package worker

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"math"
	mathrand "math/rand/v2"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/e2e/app"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/fleet"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/mediafile"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/phone"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/talk"
)

const (
	uploadsOften   = 5 // times a second for 100,000 people of the crowd
	downloadsOften = 10

	// An upload begins so long before its message. The next stage is known only
	// some seconds before it begins, so this cannot be much longer.
	leadLeast  = 3 * time.Second
	leadMost   = 6 * time.Second
	leadFull   = 15 << 20 // bytes of the files with the longest lead
	planAhead  = leadMost + time.Second
	filesEvery = 100 * time.Millisecond
	keepUnused = 5 * time.Second // after the time of a message that nobody has written

	filesAtOnce  = 64        // uploads, and the same for downloads
	filesMemory  = 256 << 20 // for all of them together
	fileWait     = 30 * time.Second
	decodeRoom   = 16 << 20 // to open a picture
	openShare    = 10       // one in so many downloads is opened
	gotLimit     = 2000     // files that somebody has got and not fetched yet
	fetcherTries = 5        // to find somebody who is online

	captionChars = 1024 // the limits of the backend
	previewBytes = 8 << 10

	jobsInSecond = 1 << 10 // the number of a file is its second and its place there
)

// The counts of files. Each file that is due is then sent, late or failed. All
// three belong to the time of its message.
const (
	filesDue    = "files_due"
	filesSent   = "files_sent"
	filesLate   = "files_late"
	filesFailed = "files_failed"
	filesUnused = "files_unused" // ready or not, but their message was never written: its stage was cut off
	filesOpened = "files_opened"
	filesBroken = "files_broken"
	bytesUp     = "bytes_up"
	bytesDown   = "bytes_down"

	downloadsDue    = "downloads_due"
	downloadsMissed = "downloads_missed" // nobody had a file to fetch, or no room was left
)

// files is what people do with files in a run that imitates a day: they upload one
// some seconds before they send it, and fetch those that they have got.
type files struct {
	p    *play
	work sync.WaitGroup // uploads and downloads

	// Only run uses these.
	second  int       // the first one whose uploads are not planned yet
	placed  int       // how many of its files are done
	taken   time.Time // no message before this can get a file any more
	fetched int       // the first second whose downloads are not planned yet
	fetches []fetch

	mu       sync.Mutex
	often    [2]float64         // uploads and downloads a second for 100,000 people
	jobs     map[uint64]*upload // by the number of the message
	waiting  []*upload          // in the order of their messages
	sending  int                // uploads that are running
	fetching int                // downloads that are running
	memory   int                // that both use
	got      []gotFile
	turn     int // of got: the next one that is replaced
	begun    int // uploads so far
	checked  int // downloads so far
}

// upload is a file that goes with a message.
type upload struct {
	n       uint64 // of the message
	from    *phone.Phone
	due     time.Time
	family  talk.Family
	spec    mediafile.Spec
	done    bool
	err     error
	content app.Content
	size    int
}

func (u *upload) begins() time.Time {
	share := min(float64(u.spec.Bytes)/leadFull, 1)
	return u.due.Add(-leadLeast - time.Duration(share*float64(leadMost-leadLeast)))
}

// weight is the memory for a file and for its encrypted copy.
func (u *upload) weight() int { return 2 * u.spec.Bytes }

// fetch is a download that somebody will do.
type fetch struct {
	at   time.Time
	pick float64 // which of the files
}

// gotFile is a file that one of the own people has got.
type gotFile struct {
	by          *phone.Phone
	id, mime    string
	key, sha256 []byte
	size        int64
}

func newFiles(p *play) *files {
	return &files{p: p, often: [2]float64{uploadsOften, downloadsOften}, jobs: map[uint64]*upload{}}
}

// run starts uploads and downloads when they are due. It returns when ctx has
// ended and nothing is running any more.
func (f *files) run(ctx context.Context) {
	defer f.work.Wait()
	every := time.NewTicker(filesEvery)
	defer every.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-every.C:
		}
		if f.p.track.ended() {
			continue // what is running may end
		}
		at := time.Now()
		f.plan(at)
		f.planFetches(at)
		if f.p.halted() == "" {
			f.upload(ctx, at)
			f.download(ctx, at)
		}
		f.forget(at)
	}
}

// mean is how many jobs a second has on average, in the whole crowd.
func mean(rate float64, crowd int) float64 {
	if crowd < fewUsers {
		return 0
	}
	return max(rate*float64(crowd)/100_000, seldom)
}

// jobsOf are the jobs of a second: their places in it, in order. They follow only
// from the seed, the second and the crowd, so all workers know the same ones. The
// number is rounded at random, so that the mean is right.
func jobsOf(seed, stream uint64, second int, often float64) []float64 {
	dice := mathrand.New(mathrand.NewPCG(seed^stream, uint64(second)))
	list := make([]float64, min(int(math.Floor(often+dice.Float64())), jobsInSecond))
	for i := range list {
		list[i] = dice.Float64()
	}
	slices.Sort(list)
	return list
}

// The streams of the random numbers. Whoever changes them changes the plan.
const (
	uploadStream   = 0x7570_6c6f_6164
	downloadStream = 0x646f_776e
	pickStream     = 0x7069_636b
)

// at is when a second of the run begins.
func (f *files) at(second int) time.Time { return f.p.start.Add(time.Duration(second) * time.Second) }

// known reports whether there is a stage at a time.
func (f *files) known(at time.Time) bool {
	return slices.ContainsFunc(f.p.track.list(), func(p part) bool { return !at.Before(p.Start) && at.Before(p.until) })
}

// plan finds the messages for the files of the next seconds. All workers go
// through all files in the same order, so that no message gets two of them.
func (f *files) plan(now time.Time) {
	f.mu.Lock()
	rate := f.often[0]
	f.mu.Unlock()
	for ; f.at(f.second).Before(now.Add(planAhead)); f.second++ {
		begins := f.at(f.second)
		if !f.known(begins) {
			if begins.Add(time.Second).After(now) {
				return // its stage may still come
			}
			continue
		}
		seed := f.p.setup.Talk.Seed
		places := jobsOf(seed, uploadStream, f.second, mean(rate, f.p.track.Level(begins).Crowd()))
		for ; f.placed < len(places); f.placed++ {
			at := begins.Add(time.Duration(places[f.placed] * float64(time.Second)))
			if at.Before(f.taken) {
				at = f.taken
			}
			n, m, due, ok := f.p.next(at)
			if !ok {
				if at.After(now) {
					return // the same
				}
				continue // nobody writes any more
			}
			if m.From < 2 {
				continue // only the first two write yet
			}
			f.taken = due.Add(1)
			f.assign(uint64(f.second)*jobsInSecond+uint64(f.placed), n, m, due)
		}
		f.placed = 0
	}
}

// assign gives file k to message n, if its sender belongs to this worker.
func (f *files) assign(k, n uint64, m fleet.Message, due time.Time) {
	from := f.p.mine(m.From)
	if from == nil {
		return
	}
	u := &upload{n: n, from: from, due: due}
	u.family, u.spec = f.p.setup.Talk.File(k)
	f.mu.Lock()
	defer f.mu.Unlock()
	f.jobs[n] = u
	if u.family == talk.GIF {
		u.content, u.size, u.done = link(k)
		return
	}
	f.waiting = append(f.waiting, u)
}

// link is a picture of GIPHY, as the app sends it. Nobody opens it.
func link(k uint64) (app.Content, int, bool) {
	id := fmt.Sprintf("load%014x", k)
	gif := &app.Gif{GiphyID: id, URL: "https://media.giphy.com/media/" + id + "/giphy.gif", Width: 480, Height: 270}
	return app.Content{Gif: gif}, len(gif.URL), true
}

// room reports whether something of this size may start. Something that is larger
// than the limit gets it alone. It needs mu.
func (f *files) room(running, weight int) bool {
	return running < filesAtOnce && (f.memory == 0 || f.memory+weight <= filesMemory)
}

// upload starts what is due. If there is no room, the later ones wait too, so that
// a large file is not passed for ever.
func (f *files) upload(ctx context.Context, now time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	full := false
	f.waiting = slices.DeleteFunc(f.waiting, func(u *upload) bool {
		if f.jobs[u.n] != u || !u.due.After(now) {
			return true // too late: take or forget says so
		}
		if full || u.begins().After(now) {
			return false
		}
		if full = !f.room(f.sending, u.weight()); full {
			return false
		}
		f.sending++
		f.begun++
		f.memory += u.weight()
		f.work.Go(func() { f.send(ctx, u) })
		return true
	})
}

func (f *files) send(ctx context.Context, u *upload) {
	ctx, cancel := context.WithTimeout(ctx, fileWait)
	defer cancel()
	content, err := f.store(ctx, u)
	f.mu.Lock()
	defer f.mu.Unlock()
	f.sending--
	f.memory -= u.weight()
	u.done, u.err, u.content = true, err, content
	if content.Media != nil {
		u.size = int(content.Media.SizeBytes)
	}
}

// store makes a file, encrypts and uploads it. A repeated upload has the same key,
// so there is never a second file.
func (f *files) store(ctx context.Context, u *upload) (app.Content, error) {
	stats := f.p.world.Stats
	fail := func(err error) (app.Content, error) {
		if !errors.Is(ctx.Err(), context.Canceled) { // the run is over
			stats.Count(time.Now(), "upload_failed", 1)
			stats.Count(time.Now(), "upload_failed_"+phone.Reason(err), 1)
		}
		return app.Content{}, err
	}
	made, err := mediafile.Make(u.spec)
	if err != nil {
		return fail(err)
	}
	key := make([]byte, mediafile.KeySize)
	_, _ = rand.Read(key) // never fails
	sealed, err := mediafile.Seal(made.Data, key)
	if err != nil {
		return fail(err)
	}
	made.Data = nil
	kind := kindOf(u.family)
	began := time.Now()
	up, err := u.from.Store(ctx, uuid.New(), kind, sealed)
	stats.Count(time.Now(), bytesUp, up.Sent)
	if err != nil {
		return fail(err)
	}
	stats.Time("upload", began, time.Now())
	return app.Content{Media: &app.Media{
		FileID: up.ID, Kind: kind, Key: key, SHA256: up.SHA256[:], SizeBytes: int64(len(sealed)),
		MimeType: made.MIME, FileName: made.Name, Preview: made.Preview[:min(len(made.Preview), previewBytes)],
		Width: int32(made.Width), Height: int32(made.Height), DurationMS: int32(made.Length.Milliseconds()),
		Caption: f.caption(u),
	}}, nil
}

// kindOf is the kind of the backend. It has no stickers: they go as photos.
func kindOf(f talk.Family) string {
	if f == talk.Sticker {
		return talk.Photo.String()
	}
	return f.String()
}

// caption is what the message would have said without the file. Voice notes and
// stickers have none.
func (f *files) caption(u *upload) string {
	if u.family == talk.Voice || u.family == talk.Sticker {
		return ""
	}
	t := f.p.setup.Talk
	return shorten(t.Text(u.n, t.Item(u.n)), captionChars)
}

// shorten cuts a text to so many characters, if possible between two words.
func shorten(text string, chars int) string {
	if utf8.RuneCountInString(text) <= chars {
		return text
	}
	end, n := 0, 0
	for end = range text {
		if n == chars {
			break
		}
		n++
	}
	if space := strings.LastIndexAny(text[:end], " \n"); space > 0 {
		end = space
	}
	return text[:end]
}

// take gives the file that goes with message number n of a person, and its size. It
// is false if none was meant for it, or if it is not there yet.
func (f *files) take(n uint64, from *phone.Phone) (app.Content, talk.Family, int, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	u := f.jobs[n]
	if u == nil || u.from != from {
		return app.Content{}, talk.Fixed, 0, false
	}
	delete(f.jobs, n)
	if u.family == talk.GIF {
		return u.content, u.family, u.size, true
	}
	stats := f.p.world.Stats
	stats.Count(u.due, filesDue, 1)
	switch {
	case !u.done:
		stats.Count(u.due, filesLate, 1)
	case u.err != nil:
		stats.Count(u.due, filesFailed, 1)
	default:
		stats.Count(u.due, filesSent, 1)
		return u.content, u.family, u.size, true
	}
	return app.Content{}, talk.Fixed, 0, false
}

// forget drops files whose messages were not written.
func (f *files) forget(now time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for n, u := range f.jobs {
		if now.Sub(u.due) < keepUnused {
			continue
		}
		delete(f.jobs, n)
		if u.family != talk.GIF {
			f.p.world.Stats.Count(now, filesUnused, 1)
		}
	}
}

// arrived says that one of the own people has got a file. It must not block.
func (f *files) arrived(by *phone.Phone, m *app.Media) {
	f.keep(gotFile{by: by, id: m.FileID, mime: m.MimeType, key: m.Key, sha256: m.SHA256, size: m.SizeBytes})
}

func (f *files) keep(g gotFile) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.got) < gotLimit {
		f.got = append(f.got, g)
		return
	}
	f.got[f.turn%gotLimit] = g
	f.turn++
}

// planFetches finds the downloads of this worker until now. Together all workers
// have as many as the crowd wants.
func (f *files) planFetches(now time.Time) {
	seed, shape := f.p.setup.Talk.Seed, f.p.setup.Shape
	workers := shape.Chats // those of the others hold calls
	if shape.Turn == 0 || workers == 0 {
		workers = shape.Workers()
	}
	f.mu.Lock()
	rate := f.often[1]
	f.mu.Unlock()
	for ; !f.at(f.fetched).After(now); f.fetched++ {
		begins := f.at(f.fetched)
		if !f.known(begins) {
			continue
		}
		dice := mathrand.New(mathrand.NewPCG(seed^pickStream, uint64(f.fetched)))
		for _, place := range jobsOf(seed, downloadStream, f.fetched, mean(rate, f.p.track.Level(begins).Crowd())) {
			owner, pick := dice.IntN(workers), dice.Float64()
			if owner == f.p.setup.Worker {
				f.fetches = append(f.fetches, fetch{begins.Add(time.Duration(place * float64(time.Second))), pick})
			}
		}
	}
}

// download starts the downloads that are due.
func (f *files) download(ctx context.Context, now time.Time) {
	for len(f.fetches) > 0 && !f.fetches[0].at.After(now) {
		due := f.fetches[0]
		f.fetches = f.fetches[1:]
		stats := f.p.world.Stats
		stats.Count(due.at, downloadsDue, 1)
		if now.Sub(due.at) > keepUnused || !f.start(ctx, due.pick) {
			stats.Count(due.at, downloadsMissed, 1)
		}
	}
}

// start lets somebody fetch a file. Nobody fetches the same one twice.
func (f *files) start(ctx context.Context, pick float64) bool {
	g, ok := f.choose(pick)
	if !ok {
		return false
	}
	f.mu.Lock()
	open, weight := f.checked%openShare == 0, 0
	if open {
		weight = 2*int(g.size) + decodeRoom
	}
	if !f.room(f.fetching, weight) {
		f.mu.Unlock()
		f.keep(g)
		return false
	}
	f.checked++
	f.fetching++
	f.memory += weight
	f.mu.Unlock()
	f.work.Go(func() {
		defer func() {
			f.mu.Lock()
			defer f.mu.Unlock()
			f.fetching--
			f.memory -= weight
		}()
		f.fetch(ctx, g, open)
	})
	return true
}

// choose takes a file of somebody who is online. It asks the phones without mu,
// because they hold their own locks when they call arrived.
func (f *files) choose(pick float64) (gotFile, bool) {
	var away []gotFile
	defer func() {
		for _, g := range away {
			f.keep(g)
		}
	}()
	for range fetcherTries {
		f.mu.Lock()
		n := len(f.got)
		if n == 0 {
			f.mu.Unlock()
			break
		}
		i := min(int(pick*float64(n)), n-1)
		g := f.got[i]
		f.got[i] = f.got[n-1]
		f.got[n-1] = gotFile{}
		f.got = f.got[:n-1]
		f.mu.Unlock()
		if g.by.Online() {
			return g, true
		}
		away = append(away, g)
	}
	return gotFile{}, false
}

// fetch downloads a file, compares its checksum with that of the message, and
// opens it if asked to.
func (f *files) fetch(ctx context.Context, g gotFile, open bool) {
	ctx, cancel := context.WithTimeout(ctx, fileWait)
	defer cancel()
	stats, began := f.p.world.Stats, time.Now()
	came, err := g.by.Fetch(ctx, g.id, g.size, open)
	now := time.Now()
	stats.Count(now, bytesDown, came.Bytes)
	switch {
	case errors.Is(err, phone.ErrFile), err == nil && string(came.SHA256[:]) != string(g.sha256):
		stats.Count(now, filesBroken, 1)
		return
	case errors.Is(ctx.Err(), context.Canceled):
		return // the run is over
	case err != nil:
		stats.Count(now, "download_failed", 1)
		stats.Count(now, "download_failed_"+phone.Reason(err), 1)
		return
	}
	stats.Time("download", began, now)
	if !open {
		return
	}
	plain, err := mediafile.Open(came.Data, g.key)
	if err == nil {
		err = mediafile.Check(g.mime, plain)
	}
	if err != nil {
		stats.Count(now, filesBroken, 1)
		return
	}
	stats.Count(now, filesOpened, 1)
}
