package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/access"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/evidence"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/stats"
)

const (
	maxBody    = 64 << 20 // the list of all users
	callWait   = 30 * time.Second
	pathPrefix = "/v1/"

	generationHeader = "Load-Generation"
)

type drainRequest struct {
	Longest time.Duration `json:"longest"`
}

type catchUpRequest struct {
	PerSecond float64       `json:"per_second"`
	Longest   time.Duration `json:"longest"`
}

// Handler is the API for the controller.
func (w *Worker) Handler() http.Handler {
	mux := http.NewServeMux()
	handle(mux, "GET "+statusPath, func(struct{}) (Status, error) { return w.Status(), nil })
	handleFor(mux, "POST "+preparePath, func(r *http.Request, in Setup) (struct{}, error) { return struct{}{}, w.prepareBy(generation(r), in) })
	handle(mux, "GET own", func(struct{}) ([]uuid.UUID, error) { return w.Own() })
	handle(mux, "POST meet", func(in []uuid.UUID) (struct{}, error) { return struct{}{}, w.Meet(in) })
	handle(mux, "GET made", func(struct{}) (map[int]uuid.UUID, error) { return w.Made() })
	handle(mux, "POST join", func(in []uuid.UUID) (struct{}, error) { return struct{}{}, w.Join(in) })
	handle(mux, "POST follow", func(in []Command) (struct{}, error) { return struct{}{}, w.Follow(in) })
	handle(mux, "POST drain", func(in drainRequest) (struct{}, error) { return struct{}{}, w.Drain(in.Longest) })
	handle(mux, "POST catch-up", func(in catchUpRequest) (struct{}, error) { return struct{}{}, w.CatchUp(in.PerSecond, in.Longest) })
	handle(mux, "POST finish", func(struct{}) (struct{}, error) { return struct{}{}, w.Finish() })
	handle(mux, "GET summary", func(struct{}) (evidence.Summary, error) { return w.Summary() })
	mux.HandleFunc("GET "+pathPrefix+"windows", func(rw http.ResponseWriter, r *http.Request) {
		from, err := strconv.Atoi(r.URL.Query().Get("from"))
		if err != nil {
			refuse(rw, http.StatusBadRequest, err)
			return
		}
		w.mu.Lock()
		p := w.play
		w.mu.Unlock()
		windows := []stats.Window{}
		if p != nil {
			windows = append(windows, p.world.Stats.Since(from)...)
		}
		send(rw, windows)
	})
	mux.HandleFunc("GET "+pathPrefix+"evidence/{number}", func(rw http.ResponseWriter, r *http.Request) {
		number, err := strconv.Atoi(r.PathValue("number"))
		summary, notYet := w.Summary()
		if err = errors.Join(err, notYet); err != nil || number < 0 || number >= summary.Files {
			refuse(rw, http.StatusConflict, fmt.Errorf("there is no such file: %w", err))
			return
		}
		w.mu.Lock()
		run := w.setup.Run
		w.mu.Unlock()
		http.ServeFile(rw, r, filepath.Join(w.data, fmt.Sprintf("run-%d", run), "evidence", evidence.Name(summary.Worker, number)))
	})
	return w.led(mux)
}

const (
	preparePath = "prepare"
	statusPath  = "status"
)

// generation is the number of the controller that asks, or 0 if it has none.
func generation(r *http.Request) int {
	n, _ := strconv.Atoi(r.Header.Get(generationHeader))
	return n
}

// led answers questions of everybody, but takes orders only from the newest
// controller of the run. An older one does not keep the run going either. A
// controller that only asks for the status does not count as the newest: it can
// belong to another run. For a new run the count begins again with prepare.
func (w *Worker) led(next http.Handler) http.Handler {
	return http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		path := strings.TrimPrefix(r.URL.Path, pathPrefix)
		if path != preparePath && !w.follows(generation(r), path != statusPath) && r.Method != http.MethodGet {
			refuse(rw, http.StatusConflict, errOld)
			return
		}
		next.ServeHTTP(rw, r)
	})
}

var errOld = fmt.Errorf("%w: another controller has taken over the run", ErrOrder)

// follows notes that a controller is there. It is false for one that is not the
// newest any more.
func (w *Worker) follows(generation int, leads bool) bool {
	w.mu.Lock()
	if generation < w.generation {
		w.mu.Unlock()
		return false
	}
	if leads {
		w.generation = generation
	}
	w.mu.Unlock()
	w.touch()
	return true
}

// prepareBy is Prepare for the controller with this number.
func (w *Worker) prepareBy(generation int, s Setup) error {
	w.mu.Lock()
	old := s.Run == w.run && generation < w.generation
	w.mu.Unlock()
	if old {
		return errOld
	}
	if err := w.Prepare(s); err != nil {
		return err
	}
	w.mu.Lock()
	w.generation = generation
	w.mu.Unlock()
	w.touch()
	return nil
}

func handle[In, Out any](mux *http.ServeMux, route string, do func(In) (Out, error)) {
	handleFor(mux, route, func(_ *http.Request, in In) (Out, error) { return do(in) })
}

func handleFor[In, Out any](mux *http.ServeMux, route string, do func(*http.Request, In) (Out, error)) {
	method, path, _ := strings.Cut(route, " ")
	mux.HandleFunc(method+" "+pathPrefix+path, func(rw http.ResponseWriter, r *http.Request) {
		var in In
		if method == http.MethodPost {
			if err := json.NewDecoder(http.MaxBytesReader(rw, r.Body, maxBody)).Decode(&in); err != nil {
				refuse(rw, http.StatusBadRequest, err)
				return
			}
		}
		out, err := do(r, in)
		if errors.Is(err, ErrOrder) {
			refuse(rw, http.StatusConflict, err)
			return
		}
		if err != nil {
			refuse(rw, http.StatusUnprocessableEntity, err)
			return
		}
		send(rw, out)
	})
}

func refuse(rw http.ResponseWriter, status int, err error) { http.Error(rw, err.Error(), status) }

func send(rw http.ResponseWriter, body any) {
	rw.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(rw).Encode(body) // the caller sees that the answer is cut off
}

// Client is a worker as the controller sees it.
type Client struct {
	// Generation counts the controllers of a run. A worker refuses an older one than
	// it has heard of, so two of them can never lead the same run.
	Generation int

	url   string
	token access.Token
	http  http.Client
}

// NewClient makes a client. Its requests end after half a minute, but not the
// downloads.
func NewClient(address string, token access.Token) *Client {
	return &Client{url: strings.TrimSuffix(address, "/"), token: token}
}

func (c *Client) open(ctx context.Context, method, path string, in any) (*http.Response, error) {
	body, err := json.Marshal(in)
	if err != nil {
		return nil, fmt.Errorf("worker: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.url+pathPrefix+path, bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("worker: %w", err)
	}
	req.Header.Set(generationHeader, strconv.Itoa(c.Generation))
	c.token.Sign(req)
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, fmt.Errorf("worker: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		defer func() { _ = resp.Body.Close() }()
		text, _ := io.ReadAll(io.LimitReader(resp.Body, 1000))
		err := fmt.Errorf("worker: %s: status %d: %s", path, resp.StatusCode, strings.TrimSpace(string(text)))
		if resp.StatusCode/100 == 4 {
			err = fmt.Errorf("%w: %w", ErrOrder, err)
		}
		return nil, err
	}
	return resp, nil
}

func (c *Client) call(ctx context.Context, method, path string, in, out any) error {
	ctx, cancel := context.WithTimeout(ctx, callWait)
	defer cancel()
	resp, err := c.open(ctx, method, path, in)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if out == nil {
		return nil
	}
	if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
		return fmt.Errorf("worker: %s: %w", path, err)
	}
	return nil
}

// Status asks how far the worker is.
func (c *Client) Status(ctx context.Context) (s Status, err error) {
	return s, c.call(ctx, http.MethodGet, "status", nil, &s)
}

// Prepare is Worker.Prepare.
func (c *Client) Prepare(ctx context.Context, s Setup) error {
	s.Arch = runtime.GOARCH
	return c.call(ctx, http.MethodPost, "prepare", s, nil)
}

// Own is Worker.Own.
func (c *Client) Own(ctx context.Context) (ids []uuid.UUID, err error) {
	return ids, c.call(ctx, http.MethodGet, "own", nil, &ids)
}

// Meet is Worker.Meet.
func (c *Client) Meet(ctx context.Context, users []uuid.UUID) error {
	return c.call(ctx, http.MethodPost, "meet", users, nil)
}

// Made is Worker.Made.
func (c *Client) Made(ctx context.Context) (groups map[int]uuid.UUID, err error) {
	return groups, c.call(ctx, http.MethodGet, "made", nil, &groups)
}

// Join is Worker.Join.
func (c *Client) Join(ctx context.Context, groups []uuid.UUID) error {
	return c.call(ctx, http.MethodPost, "join", groups, nil)
}

// Follow is Worker.Follow.
func (c *Client) Follow(ctx context.Context, stages []Command) error {
	return c.call(ctx, http.MethodPost, "follow", stages, nil)
}

// Drain is Worker.Drain.
func (c *Client) Drain(ctx context.Context, longest time.Duration) error {
	return c.call(ctx, http.MethodPost, "drain", drainRequest{longest}, nil)
}

// CatchUp is Worker.CatchUp.
func (c *Client) CatchUp(ctx context.Context, perSecond float64, longest time.Duration) error {
	return c.call(ctx, http.MethodPost, "catch-up", catchUpRequest{perSecond, longest}, nil)
}

// Finish is Worker.Finish.
func (c *Client) Finish(ctx context.Context) error {
	return c.call(ctx, http.MethodPost, "finish", nil, nil)
}

// Summary is Worker.Summary.
func (c *Client) Summary(ctx context.Context) (s evidence.Summary, err error) {
	return s, c.call(ctx, http.MethodGet, "summary", nil, &s)
}

// Windows returns the finished windows from an index on.
func (c *Client) Windows(ctx context.Context, from int) (w []stats.Window, err error) {
	return w, c.call(ctx, http.MethodGet, "windows?from="+strconv.Itoa(from), nil, &w)
}

// Evidence copies the files of a finished run into a folder.
func (c *Client) Evidence(ctx context.Context, s evidence.Summary, dir string) error {
	for n := range s.Files {
		resp, err := c.open(ctx, http.MethodGet, "evidence/"+strconv.Itoa(n), nil)
		if err != nil {
			return err
		}
		err = save(filepath.Join(dir, evidence.Name(s.Worker, n)), resp.Body)
		_ = resp.Body.Close()
		if err != nil {
			return err
		}
	}
	return nil
}

func save(path string, from io.Reader) error {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return fmt.Errorf("save the evidence: %w", err)
	}
	if _, err := io.Copy(f, from); err != nil {
		_ = f.Close()
		return fmt.Errorf("save the evidence: %w", err)
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("save the evidence: %w", err)
	}
	return nil
}
