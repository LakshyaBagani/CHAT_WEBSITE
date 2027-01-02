package worker

import (
	"context"
	"log/slog"
	"math"
	"net/http/httptest"
	"runtime"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/e2e/app"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/audit"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/fake"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/fleet"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/mediafile"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/phone"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/stats"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/talk"
)

// afternoon is a run of a few seconds in which people send many more files than
// the plan wants.
type afternoon struct {
	*crew

	workers []*Worker
}

func newAfternoon(t *testing.T, shape fleet.Shape, profile *talk.Profile, faults fake.StorageFaults) *afternoon {
	t.Helper()
	if testing.Short() {
		t.Skip("takes half a minute")
	}
	b := fake.New()
	t.Cleanup(b.Close)
	b.BreakStorage(faults)
	a := &afternoon{crew: &crew{T: t, backend: b, shape: shape}}
	for i := range shape.Workers() {
		w := New(t.TempDir(), slog.New(slog.NewJSONHandler(&a.log, nil)))
		t.Cleanup(w.Close)
		server := httptest.NewServer(token.Guard(w.Handler()))
		t.Cleanup(server.Close)
		a.workers = append(a.workers, w)
		a.clients = append(a.clients, NewClient(server.URL, token))
		a.must(w.Prepare(Setup{Run: 9, Worker: i, Shape: shape, Gateways: []string{b.URL}, Codes: []string{b.URL}, PerSecond: 5000, Talk: profile, Arch: runtime.GOARCH}))
	}
	a.reach(Accounts)
	var lists [][]uuid.UUID
	for _, w := range a.workers {
		ids, err := w.Own()
		a.must(err)
		lists = append(lists, ids)
	}
	users, err := Merge(shape, lists)
	a.must(err)
	for _, w := range a.workers {
		a.must(w.Meet(users))
	}
	a.reach(Groups)
	groups := make([]uuid.UUID, shape.Groups())
	for _, w := range a.workers {
		made, err := w.Made()
		a.must(err)
		for g, id := range made {
			groups[g] = id
		}
	}
	for _, w := range a.workers {
		a.must(w.Join(groups))
	}
	return a
}

// play runs one stage with so many uploads and downloads a second.
func (a *afternoon) play(uploads, downloads float64, s plan.Stage) (*audit.Report, []stats.Window) {
	a.Helper()
	a.start = time.Now().Add(300 * time.Millisecond)
	command := Command{Stage: s, Before: s.Level, Start: a.start}
	a.base = s.Sent(s.Level, s.Length())
	rate := 100_000 / float64(s.Level.Users)
	for _, w := range a.workers {
		a.must(w.Follow([]Command{command}))
		f := w.play.people.files // it looks at its plan for the first time after filesEvery
		f.mu.Lock()
		f.often = [2]float64{uploads * rate, downloads * rate}
		f.mu.Unlock()
	}
	a.sleep(a.start.Add(s.Length()))
	r, windows := a.finish()
	for i, w := range a.workers {
		if f := w.play.people.files; f.sending != 0 || f.fetching != 0 || f.memory != 0 {
			a.Errorf("worker %d has %d uploads, %d downloads and %d bytes after the end", i, f.sending, f.fetching, f.memory)
		}
	}
	if want := int64(Number(a.base)); r.Verdict != audit.Pass || r.Planned != want || r.Confirmed != want {
		a.Errorf("want %d messages: %+v", want, r)
	}
	return r, windows
}

func small(users int) fleet.Shape { return fleet.Shape{Seed: 1, Users: users, Chats: 2, Daily: true} }

// stage is one in which others than the first two write for so long.
func stage(users int, sends float64, hold time.Duration) plan.Stage {
	return plan.Stage{Name: "files", Hold: joinedFor + hold, Level: plan.Level{Users: users, Senders: users / 2, Sends: sends}}
}

// only is the profile of a day with other files.
func only(kinds ...talk.Kind) *talk.Profile {
	p := talk.Daily(4)
	p.Files = kinds
	return p
}

// everything has each format equally often, and no large file.
func everything() *talk.Profile {
	one := func(name string, least int) []talk.Format {
		return []talk.Format{{Name: name, Share: 1, Least: least, Most: 2 * least}}
	}
	return only(
		talk.Kind{Family: talk.Photo, Share: 0.3, Formats: []talk.Format{
			{Name: mediafile.JPEG, Share: 0.4, Least: 30 << 10, Most: 300 << 10}, {Name: mediafile.PNG, Share: 0.3, Least: 30 << 10, Most: 100 << 10},
			{Name: mediafile.WebP, Share: 0.3, Least: 30 << 10, Most: 100 << 10},
		}},
		talk.Kind{Family: talk.Video, Share: 0.1, Formats: one(mediafile.MP4, 500<<10)},
		talk.Kind{Family: talk.GIF, Share: 0.1},
		talk.Kind{Family: talk.Sticker, Share: 0.15, Formats: one(mediafile.Sticker, 5<<10)},
		talk.Kind{Family: talk.Voice, Share: 0.15, Formats: one(mediafile.Opus, 20<<10)},
		talk.Kind{Family: talk.Document, Share: 0.2, Formats: []talk.Format{
			{Name: mediafile.PDF, Share: 0.4, Least: 10 << 10, Most: 200 << 10}, {Name: mediafile.Plain, Share: 0.3, Least: 10 << 10, Most: 20 << 10},
			{Name: mediafile.GIF, Share: 0.3, Least: 50 << 10, Most: 100 << 10},
		}},
	)
}

func isSum(t *testing.T, windows []stats.Window) (due, sent, late, failed int64) {
	t.Helper()
	due, sent, late, failed = sum(windows, filesDue), sum(windows, filesSent), sum(windows, filesLate), sum(windows, filesFailed)
	if due == 0 || due != sent+late+failed {
		t.Errorf("%d files were due, and %d sent, %d late, %d failed", due, sent, late, failed)
	}
	return due, sent, late, failed
}

// W05 to W08: people send files of all formats and fetch them, and all of that
// is right.
func TestW05to08PeopleSendAndFetchFiles(t *testing.T) {
	t.Parallel()
	a := newAfternoon(t, small(60), everything(), fake.StorageFaults{})
	r, windows := a.play(8, 12, stage(60, 25, 8*time.Second))
	due, sent, _, _ := isSum(t, windows)
	if sent != due || due < 40 {
		t.Errorf("%d of %d files were sent", sent, due)
	}
	files := a.backend.Files()
	kinds := map[string]int{}
	var bytes int64
	for _, f := range files {
		kinds[f.Kind]++
		bytes += f.Size
		if !f.Ready {
			t.Errorf("a %s was not completed", f.Kind)
		}
	}
	if int64(len(files)) < sent || len(kinds) != 4 || sum(windows, bytesUp) != bytes {
		t.Errorf("the storage has %d files (%v) with %d bytes, and people say %d", len(files), kinds, bytes, sum(windows, bytesUp))
	}
	var planned int64 // as the evidence has it
	for _, family := range []talk.Family{talk.Photo, talk.Video, talk.Voice, talk.Document, talk.Sticker} {
		if of := r.Families[family.String()]; of != nil {
			planned += of.Confirmed
		}
	}
	if planned != sent {
		t.Errorf("%d messages with files are in the evidence, and %d were sent", planned, sent)
	}
	fetched := a.backend.Requests()["GET storage"]
	if opened := sum(windows, filesOpened); opened < 5 || sum(windows, filesBroken) != 0 || int64(fetched) != sum(windows, downloadsDue)-sum(windows, downloadsMissed) {
		t.Errorf("%d downloads, %d opened, %d broken, %d due, %d missed", fetched, opened, sum(windows, filesBroken), sum(windows, downloadsDue), sum(windows, downloadsMissed))
	}
	for _, name := range []string{"upload_failed", "download_failed", "problems", "refused"} {
		if n := sum(windows, name); n != 0 {
			t.Errorf("%s: %d", name, n)
		}
	}
	t.Logf("%d files up with %.1f MB, %d down with %.1f MB; %+v", len(files), float64(bytes)/1e6, fetched, float64(sum(windows, bytesDown))/1e6, r)
}

// W09: answers that get lost make no second file, and a storage that refuses makes
// files late or failed: the message goes out with its own text and is counted.
func TestW09UploadsThatFail(t *testing.T) {
	t.Parallel()
	a := newAfternoon(t, small(60), everything(), fake.StorageFaults{Lose: 2, Refuse: 3})
	_, windows := a.play(6, 6, stage(60, 25, 8*time.Second))
	due, sent, late, failed := isSum(t, windows)
	if late+failed < due/6 || sent < due/4 {
		t.Errorf("%d due, %d sent, %d late, %d failed", due, sent, late, failed)
	}
	ready := 0
	for _, f := range a.backend.Files() {
		if f.Ready {
			ready++
		}
	}
	// Each upload has made at most one file, whatever was repeated.
	uploads := 0
	for _, w := range a.workers {
		uploads += w.play.people.files.begun
	}
	if n := len(a.backend.Files()); n > uploads || int64(ready) < sent {
		t.Errorf("%d uploads have made %d files, %d of them ready, and %d were sent", uploads, n, ready, sent)
	}
	if sum(windows, "upload_failed") == 0 || sum(windows, filesBroken) != 0 {
		t.Errorf("%d uploads failed, %d files are broken", sum(windows, "upload_failed"), sum(windows, filesBroken))
	}
}

// W09: what changes in the storage is found by those who fetch it.
func TestW09BrokenFilesAreCounted(t *testing.T) {
	t.Parallel()
	a := newAfternoon(t, small(60), everything(), fake.StorageFaults{Spoil: 2, Short: 5, Cut: 4})
	_, windows := a.play(6, 12, stage(60, 25, 6*time.Second))
	if due, sent, _, _ := isSum(t, windows); sent != due {
		t.Errorf("%d of %d files were sent", sent, due)
	}
	done := sum(windows, downloadsDue) - sum(windows, downloadsMissed) - sum(windows, "download_failed")
	if broken := sum(windows, filesBroken); broken < done/4 || broken > done*9/10 {
		t.Errorf("%d of %d downloads are broken", broken, done)
	}
}

// W16: a file above the limit of the backend is refused, counted as failed, and
// nothing else goes in its place but the text of the message.
func TestW16TooLargeFilesFail(t *testing.T) {
	t.Parallel()
	const large = 17 << 20
	profile := only(talk.Kind{Family: talk.Photo, Share: 1, Formats: []talk.Format{{Name: mediafile.JPEG, Share: 1, Least: large, Most: large}}})
	a := newAfternoon(t, small(60), profile, fake.StorageFaults{})
	_, windows := a.play(1, 1, stage(60, 20, 8*time.Second))
	due, _, late, failed := isSum(t, windows)
	if failed < due/2 || failed+late != due || sum(windows, "upload_failed_too_large") == 0 || sum(windows, bytesUp) != 0 || len(a.backend.Files()) != 0 {
		t.Errorf("%d due, %d late, %d failed, %d refused as too large", due, late, failed, sum(windows, "upload_failed_too_large"))
	}
}

// W14: calls go on while files are uploaded.
func TestW14CallsGoOnDuringUploads(t *testing.T) {
	t.Parallel()
	shape := small(64)
	shape.Medias, shape.Pairs = 1, 2
	a := newAfternoon(t, shape, everything(), fake.StorageFaults{})
	s := stage(64, 25, 7*time.Second)
	s.Level.PairCalls = 2
	_, windows := a.play(8, 8, s)
	if due, sent, _, _ := isSum(t, windows); sent != due {
		t.Errorf("%d of %d files were sent", sent, due)
	}
	var talked, dropped int64
	for _, w := range windows {
		for name, n := range w.Counts {
			switch {
			case strings.HasPrefix(name, "call_active_ms_"):
				talked += n
			case strings.HasPrefix(name, "call_dropped"), strings.HasPrefix(name, "call_failed"):
				dropped += n
			}
		}
	}
	if talked < 10_000 || dropped != 0 {
		t.Errorf("people talked for %d ms, and %d calls were lost", talked, dropped)
	}
}

// W09: when the run is over, an upload that hangs ends at once.
func TestUploadsEndWithTheRun(t *testing.T) {
	t.Parallel()
	a := newAfternoon(t, small(60), everything(), fake.StorageFaults{Slow: time.Hour})
	s := stage(60, 20, 5*time.Second)
	began := time.Now()
	_, windows := a.play(6, 6, s)
	due, _, late, _ := isSum(t, windows)
	if late != due {
		t.Errorf("%d files were due and %d late", due, late)
	}
	if took := time.Since(began); took > s.Length()+15*time.Second {
		t.Errorf("the end took %v", took-s.Length())
	}
}

// W01 to W03: all workers find the same files, each belongs to one message that the
// plan has, no message has two, and there are as many as the crowd wants.
func TestW01to03WorkersAgreeAboutFiles(t *testing.T) {
	assigned := func(seed uint64) (all []uint64, spread []float64) {
		synctest.Test(t, func(t *testing.T) {
			line := aDay()
			plays := days(t, line, 4, seed)
			own, wait := listen(t, plays)
			ctx, stop := context.WithCancel(t.Context())
			for _, p := range plays {
				f := newFiles(p)
				f.often[0] = 1000 // 20 a second for the 2,000 people
				go func() {
					every := time.NewTicker(filesEvery)
					defer every.Stop()
					for {
						f.plan(time.Now())
						select {
						case <-ctx.Done():
							return
						case <-every.C:
						}
					}
				}()
				p.people = &people{files: f}
			}
			time.Sleep(line.Length() + time.Second)
			stop()
			wait()
			synctest.Wait()
			written := together(t, own)
			for _, p := range plays {
				for n, u := range p.people.files.jobs {
					e := written[n]
					if e.m.From != u.from.User || !p.start.Add(e.at).Equal(u.due) {
						t.Errorf("the file of message %d belongs to %d at %v, but %d writes it at %v", n, u.from.User, u.due.Sub(p.start), e.m.From, e.at)
					}
					all = append(all, n)
					spread = append(spread, math.Mod(e.at.Seconds(), 1))
				}
			}
		})
		slices.Sort(all)
		return all, spread
	}
	one, spread := assigned(5)
	if again, _ := assigned(5); !slices.Equal(one, again) {
		t.Error("the same seed has given other files")
	}
	if other, _ := assigned(6); slices.Equal(one, other) {
		t.Error("another seed has given the same files")
	}
	if u := slices.Compact(slices.Clone(one)); len(u) != len(one) {
		t.Errorf("%d messages have more than one file", len(one)-len(u))
	}
	// 20 a second for 30 seconds: in the first ten only the first two users write.
	if n := len(one); n < 550 || n > 650 {
		t.Errorf("there are %d files", n)
	}
	var mean float64
	for _, s := range spread {
		mean += s / float64(len(spread))
	}
	if math.Abs(mean-0.5) > 0.05 {
		t.Errorf("the files are at %.2f of their seconds on average", mean)
	}
}

// W02 and W04: the number of jobs is right on average for every crowd, also far
// below one a second, and so are the shares of the kinds.
func TestW02W04SharesOverManyJobs(t *testing.T) {
	for crowd, want := range map[int]float64{49: 0, 50: 0.05, 2500: 0.125, 35_000: 1.75, 250_000: 12.5} {
		jobs, seconds := 0, 200_000
		for s := range seconds {
			jobs += len(jobsOf(7, uploadStream, s, mean(uploadsOften, crowd)))
		}
		if got := float64(jobs) / float64(seconds); math.Abs(got-want) > 0.02*want {
			t.Errorf("%d people: %.4f uploads a second, not %.4f", crowd, got, want)
		}
	}
	p := talk.Daily(7)
	seen, all := map[talk.Family]float64{}, 0.0
	var bytes float64
	for s := range 20_000 {
		for i := range jobsOf(7, uploadStream, s, 5) {
			family, spec := p.File(uint64(s)*jobsInSecond + uint64(i))
			seen[family]++
			bytes += float64(spec.Bytes)
			all++
		}
	}
	for _, k := range p.Files {
		if got := seen[k.Family] / all; math.Abs(got-k.Share) > 0.01 {
			t.Errorf("%s: %.3f, not %.3f", k.Family, got, k.Share)
		}
	}
	t.Logf("a file has %.0f KB on average, links to GIPHY too", bytes/all/1000)
}

// What the media service and the chat service accept: see their MaxSize and clean.
func TestTheBackendTakesTheseFiles(t *testing.T) {
	limits := map[string]int{"photo": 16 << 20, "voice": 16 << 20, "video": 100 << 20, "document": 2 << 30}
	p := talk.Daily(3)
	f := newFiles(&play{setup: Setup{Talk: p}})
	for k := range uint64(400) {
		family, spec := p.File(k)
		if family == talk.GIF {
			c, _, ok := link(k)
			if !ok || !strings.HasPrefix(c.Gif.URL, "https://media.giphy.com/") {
				t.Fatalf("a link is %+v", c.Gif)
			}
			continue
		}
		limit, ok := limits[kindOf(family)]
		if n := mediafile.SealedSize(spec.Bytes); !ok || n > limit {
			t.Errorf("%s has %d bytes, and the limit is %d", kindOf(family), n, limit)
		}
		if c := f.caption(&upload{n: k, family: family}); utf8.RuneCountInString(c) > captionChars || !utf8.ValidString(c) {
			t.Errorf("a caption has %d characters", utf8.RuneCountInString(c))
		}
	}
	if got := shorten(strings.Repeat("ä ", 1000), captionChars); utf8.RuneCountInString(got) > captionChars || utf8.RuneCountInString(got) < captionChars-2 {
		t.Errorf("a long text was cut to %d characters", utf8.RuneCountInString(got))
	}
}

// The files that are made at the same time have a limit, and those that wait are
// late, not lost.
func TestFilesWaitForRoom(t *testing.T) {
	now := time.Now()
	who := &phone.Phone{}
	f := newFiles(&play{world: &phone.World{Stats: stats.NewRecorder(now)}})
	for n := range uint64(3) {
		u := &upload{n: n, from: who, due: now.Add(time.Second), family: talk.Photo, spec: mediafile.Spec{Bytes: 1 << 20}}
		f.jobs[n], f.waiting = u, append(f.waiting, u)
	}
	f.memory = filesMemory - 1<<20
	f.upload(t.Context(), now)
	if f.sending != 0 || len(f.waiting) != 3 {
		t.Errorf("without room %d were started, and %d wait", f.sending, len(f.waiting))
	}
	f.memory = 0
	if f.sending = filesAtOnce; f.room(f.sending, 1) {
		t.Error("too many run at the same time")
	}
	if !f.room(0, 2*filesMemory) {
		t.Error("a file that is larger than the limit never starts")
	}
	f.upload(t.Context(), now.Add(time.Second))
	if len(f.waiting) != 0 {
		t.Error("what is too late still waits")
	}
	if _, _, _, ok := f.take(0, who); ok {
		t.Error("a file that is not there was given")
	}
	if _, _, _, ok := f.take(1, &phone.Phone{}); ok {
		t.Error("somebody else got a file")
	}
	f.forget(now.Add(time.Second + keepUnused))
	if len(f.jobs) != 0 {
		t.Errorf("%d files are kept for ever", len(f.jobs))
	}
	for range gotLimit + 5 {
		f.arrived(who, &app.Media{})
	}
	if len(f.got) != gotLimit {
		t.Errorf("%d files wait to be fetched", len(f.got))
	}
	f.p.world.Stats.End(func() map[string]int64 { return nil })
	w := f.p.world.Stats.Since(0)
	if sum(w, filesDue) != 1 || sum(w, filesLate) != 1 || sum(w, filesUnused) != 2 {
		t.Errorf("counted: %+v", w[0].Counts)
	}
}
