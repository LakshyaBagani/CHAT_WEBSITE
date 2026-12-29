//go:build capacity

package worker

import (
	"bufio"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"math"
	"os"
	"os/exec"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/fake"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/fleet"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/phone"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/stats"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/talk"
)

// TestCapacity plays one worker against a fake backend in a process of its own,
// and says what that costs:
//
//	go test -tags capacity -run TestCapacity -v ./worker -phones 24000 -messages 1667
//
// Many computers cannot open that many connections to themselves in half a minute.
// Then it runs in a Linux container: build it with "go test -c" and GOOS=linux.
var (
	phones   = flag.Int("phones", 2000, "that are online")
	messages = flag.Float64("messages", 100, "a second")
	warm     = flag.Duration("warm", 25*time.Second, "until all are online and write")
	measured = flag.Duration("measured", 25*time.Second, "after that")
	realDay  = flag.Bool("daily", false, "people behave like on a real day; the fake backend does not tell who has read")
	profiles = flag.String("profiles", "", "folder for a profile of the processors and one of the memory")
)

const fakeRole = "CAPACITY_FAKE"

func TestMain(m *testing.M) {
	if os.Getenv(fakeRole) != "" {
		playBackend()
		return
	}
	os.Exit(m.Run())
}

// playBackend is the other process: it answers each line with what it has used.
func playBackend() {
	b := fake.New()
	defer b.Close()
	b.Life(time.Hour)
	fmt.Println(b.URL)
	for lines := bufio.NewScanner(os.Stdin); lines.Scan(); {
		fmt.Println(used().Microseconds(), resident())
	}
}

// used is the processor time of this process.
func used() time.Duration {
	var u syscall.Rusage
	if syscall.Getrusage(syscall.RUSAGE_SELF, &u) != nil {
		return 0
	}
	return time.Duration(u.Utime.Nano() + u.Stime.Nano())
}

// resident is the memory of this process, in bytes.
func resident() int64 {
	out, err := os.ReadFile("/proc/self/status")
	if err == nil {
		_, rest, _ := strings.Cut(string(out), "VmRSS:")
		rest, _, _ = strings.Cut(rest, "kB")
		out = []byte(rest)
	} else {
		out, _ = exec.Command("ps", "-o", "rss=", "-p", strconv.Itoa(os.Getpid())).Output()
	}
	kb, _ := strconv.ParseInt(strings.TrimSpace(string(out)), 10, 64)
	return kb << 10
}

// other is the process of the fake backend.
type other struct {
	in  io.WriteCloser
	out *bufio.Reader
	url string
}

func startBackend(t *testing.T) *other {
	t.Helper()
	c := exec.CommandContext(t.Context(), os.Args[0])
	c.Env, c.Stderr = append(os.Environ(), fakeRole+"=1", "GOMAXPROCS=", "GOGC=40"), os.Stderr // it may use all processors, but not all memory
	in, err := c.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	out, err := c.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = in.Close(); _ = c.Wait() })
	o := &other{in: in, out: bufio.NewReader(out)}
	line, err := o.out.ReadString('\n')
	if err != nil {
		t.Fatal(err)
	}
	o.url = strings.TrimSpace(line)
	return o
}

func (o *other) used(t *testing.T) (cpu time.Duration, memory int64) {
	t.Helper()
	var us int64
	if _, err := fmt.Fprintln(o.in); err != nil {
		t.Fatal(err)
	}
	if _, err := fmt.Fscan(o.out, &us, &memory); err != nil {
		t.Fatal(err)
	}
	return time.Duration(us) * time.Microsecond, memory
}

func TestCapacity(t *testing.T) {
	raiseFiles(t)
	phone.UseManyPorts()
	backend := startBackend(t)
	users := *phones
	level := plan.Level{Users: users, Senders: min(max(users/5, int(*messages*5)), users/2), Sends: *messages}
	shape := fleet.Shape{Seed: 1, Users: users, Pool: max(users/15, 60), Chats: 1, Toggle: 2, Turn: 20 * time.Second}
	if err := shape.Check(); err != nil {
		t.Fatal(err)
	}
	w := New(t.TempDir(), slog.New(slog.NewTextHandler(os.Stderr, nil)))
	w.touch()
	defer w.Close()
	do := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	reach := func(want State) {
		t.Helper()
		for ; w.Status().State != want || w.Status().Busy != ""; time.Sleep(50 * time.Millisecond) {
			if s := w.Status(); s.Error != "" {
				t.Fatalf("not %s: %+v", want, s)
			}
		}
	}
	setup := Setup{Run: 9, Shape: shape, Gateways: []string{backend.url}, Codes: []string{backend.url}, PerSecond: 20_000}
	if *realDay {
		setup.Talk = talk.Daily(1)
		setup.Shape.Daily = true
	}
	do(w.Prepare(setup))
	reach(Accounts)
	ids, err := w.Own()
	do(err)
	do(w.Meet(ids))
	reach(Groups)
	made, err := w.Made()
	do(err)
	groups := make([]uuid.UUID, shape.Groups())
	for g, id := range made {
		groups[g] = id
	}
	do(w.Join(groups))
	runtime.GC()
	idle := resident()

	start := time.Now().Add(100 * time.Millisecond)
	w.touch()
	few := level
	few.Users, few.Senders, few.Sends = 2, 2, plan.Probe
	do(w.Follow([]Command{{Stage: plan.Stage{Name: "all", Ramp: *warm / 2, Hold: *warm + *measured, Level: level}, Before: few, Start: start}}))
	time.Sleep(time.Until(start.Add(*warm)))
	stop := profile(t)
	from := time.Now()
	mine := used()
	theirs, _ := backend.used(t)
	time.Sleep(time.Until(from.Add(*measured)))
	w.touch()
	mine = used() - mine
	after, fakeMemory := backend.used(t)
	theirs = after - theirs
	to := time.Now()
	stop()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	memory, status, goroutines := resident(), w.Status(), runtime.NumGoroutine()
	time.Sleep(stats.Settle)

	n := func(name string) (sum float64, d stats.Dist) {
		w.play.world.Stats.Tick(time.Now().Add(stats.Width+stats.Settle), func() map[string]int64 { return nil })
		for _, o := range w.play.world.Stats.Since(int(math.Ceil(from.Sub(start).Seconds() / stats.Width.Seconds()))) {
			if at := start.Add(time.Duration(o.Index+1) * stats.Width); at.After(to) {
				break
			}
			sum += float64(o.Counts[name])
			d.Merge(o.Times[name])
		}
		return sum, d
	}
	seconds := to.Sub(from).Seconds()
	sent := *messages * seconds
	windows := math.Floor(to.Sub(start).Seconds()/10) - math.Ceil(from.Sub(start).Seconds()/10)
	rate := func(name string) float64 { sum, _ := n(name); return sum / (windows * stats.Width.Seconds()) }
	confirmed := rate(phone.Confirmed)
	_, behind := n(phone.Behind)
	_, tick := n(phone.Tick)
	const mb = 1 << 20
	t.Logf("%d phones of %d online, %d goroutines", status.Online, users, goroutines)
	t.Logf("planned %.0f messages/s: %.0f written, %.0f sent, %.0f confirmed, %.0f copies received, %d without an answer", *messages, rate(phone.Due), rate(phone.Sent), confirmed, rate(phone.Copies), status.Unsent)
	if *realDay {
		t.Logf("actions: %.1f due, %.1f confirmed and %.1f missed in a second; %.0f reads, %.0f times typing; replies %.0f missed", rate(phone.ActionsDue), rate(phone.ActionsConfirmed), rate(actionMissed), rate(phone.Reads), rate(typed), rate(replyMissed))
		t.Logf("files: %.1f due, %.1f sent, %.1f late, %.1f failed in a second", rate("files_due"), rate("files_sent"), rate("files_late"), rate("files_failed"))
	}
	t.Logf("late: median %.2f ms, p99 %.2f ms, at most %.1f ms; single tick p99 %.1f ms", behind.Millis(0.5), behind.Millis(0.99), behind.Millis(1), tick.Millis(0.99))
	t.Logf("memory of the worker: %d MB, %d MB before the first connection: %.1f KB for each phone", memory/mb, idle/mb, float64(memory-idle)/1024/float64(users))
	t.Logf("  in use: heap %d MB, stacks %d MB; from the system %d MB", m.HeapInuse/mb, m.StackInuse/mb, m.Sys/mb)
	t.Logf("processors: the worker %.2f, the fake backend %.2f (with %d MB)", mine.Seconds()/seconds, theirs.Seconds()/seconds, fakeMemory/mb)
	t.Logf("for each message, with all that belongs to it and the quiet phones: the worker %.0f us, the fake backend %.0f us", mine.Seconds()/sent*1e6, theirs.Seconds()/sent*1e6)
	if status.Online < users*99/100 || confirmed < 0.99**messages {
		t.Error("it could not do what was asked")
	}
}

// raiseFiles allows as many connections as the system lets us have.
func raiseFiles(t *testing.T) {
	var l syscall.Rlimit
	if err := syscall.Getrlimit(syscall.RLIMIT_NOFILE, &l); err != nil {
		t.Fatal(err)
	}
	l.Cur = min(l.Max, 65_536)
	if err := syscall.Setrlimit(syscall.RLIMIT_NOFILE, &l); err != nil {
		t.Log("the limit of open files stays: ", err)
	}
}
