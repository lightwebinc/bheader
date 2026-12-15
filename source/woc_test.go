package source

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lightwebinc/bheader/chain"
	"github.com/lightwebinc/bheader/internal/testchain"
)

// wocServer serves a chain the way the WhatsOnChain API does: files of
// five heights each (both ends included) and one of the newest, listed as
// absolute URLs, and the newest headers by count (count+1 of them, as the
// API answers). It counts the requests by route.
type wocServer struct {
	mu    sync.Mutex
	chain []chain.Header // from genesis
	asked map[string]int
	list  func(base string) []string // nil lists the chain's files
	busy  int                        // file requests to answer 429 first
	fat   int                        // >0: every file is this many zero bytes
	srv   *httptest.Server
}

func newWocServer(t *testing.T, hs []chain.Header) *wocServer {
	w := &wocServer{chain: hs, asked: map[string]int{}}
	w.srv = httptest.NewServer(http.HandlerFunc(w.serve))
	t.Cleanup(w.srv.Close)
	return w
}

func (w *wocServer) base() string { return w.srv.URL + "/v1/bsv/main" }

func (w *wocServer) count(route string) int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.asked[route]
}

func (w *wocServer) setList(list func(base string) []string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.list = list
}

func (w *wocServer) add(h chain.Header) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.chain = append(w.chain, h)
}

func (w *wocServer) write(rw http.ResponseWriter, hs []chain.Header) {
	for _, h := range hs {
		_, _ = rw.Write(h[:])
	}
}

func (w *wocServer) serve(rw http.ResponseWriter, r *http.Request) {
	w.mu.Lock()
	defer w.mu.Unlock()
	name, ok := strings.CutPrefix(r.URL.Path, "/v1/bsv/main/block/headers/")
	if !ok {
		http.NotFound(rw, r)
		return
	}
	w.asked[name]++
	last := len(w.chain) - 1
	// The newest file starts after the last full file of five.
	full := (last + 1) / 5 * 5
	switch name {
	case "resources":
		var files []string
		if w.list != nil {
			files = w.list(w.base())
		} else {
			for f := 0; f+4 < full; f += 5 {
				files = append(files, fmt.Sprintf("%s/block/headers/%d_%d_headers.bin", w.base(), f, f+4))
			}
			files = append(files, w.base()+"/block/headers/latest")
		}
		_ = json.NewEncoder(rw).Encode(map[string]any{"files": files})
	case "latest":
		if c := r.URL.Query().Get("count"); c != "" {
			n, err := strconv.Atoi(c)
			if err != nil || n >= 100 {
				http.Error(rw, "Count needs to be less then a 100", http.StatusBadRequest)
				return
			}
			w.write(rw, w.chain[max(0, last-n):])
			return
		}
		w.write(rw, w.chain[full:])
	default:
		if w.busy > 0 {
			w.busy--
			http.Error(rw, "too many requests", http.StatusTooManyRequests)
			return
		}
		if w.fat > 0 {
			_, _ = rw.Write(make([]byte, w.fat))
			return
		}
		first, end, ok := wocRange(name)
		if !ok || int(end) > last {
			http.NotFound(rw, r)
			return
		}
		w.write(rw, w.chain[first:end+1])
	}
}

// TestWhatsOnChainCatchesUpAndFollows: a tracker with nothing reads the
// files once, then follows the newest headers, and learns a new tip at the
// next poll without reading a file again.
func TestWhatsOnChainCatchesUpAndFollows(t *testing.T) {
	p := testchain.Params(t)
	up := testchain.Open(t, p)
	hs := append([]chain.Header{p.Genesis}, testchain.Grow(t, up, p.Genesis, 0, 140, 1)...)
	api := newWocServer(t, hs)

	tr := testchain.Open(t, p)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	src := &WhatsOnChain{Base: api.base(), Poll: 20 * time.Millisecond, Pace: time.Millisecond}
	go func() { _ = src.Run(ctx, tr) }()
	until(t, "catch up", func() bool { return tr.Tip().Hash == hs[140].Hash() })
	until(t, "the claimed height", func() bool { return tr.Stats().Sources["woc"].Claimed == 140 })
	files := api.count("resources")
	if files != 1 {
		t.Fatalf("the file list was read %d times", files)
	}

	next := testchain.Grow(t, up, hs[140], 140, 1, 1)[0]
	api.add(next)
	until(t, "the new tip", func() bool { return tr.Tip().Hash == next.Hash() })
	if api.count("resources") != files {
		t.Fatal("a tracker inside the newest headers read the file list again")
	}
	if st := tr.Stats().Sources["woc"]; st.Err != "" {
		t.Fatalf("source error %q", st.Err)
	}
}

// TestWhatsOnChainInsideTheNewestReadsNoFile: a tracker within reach of the
// newest headers asks for nothing else.
func TestWhatsOnChainInsideTheNewestReadsNoFile(t *testing.T) {
	p := testchain.Params(t)
	tr := testchain.Open(t, p)
	hs := append([]chain.Header{p.Genesis}, testchain.Grow(t, tr, p.Genesis, 0, 30, 1)...)
	api := newWocServer(t, hs)
	claimed, err := (&WhatsOnChain{}).sync(context.Background(), api.srv.Client(), api.base(), tr)
	if err != nil || claimed != 30 {
		t.Fatalf("claimed %d, err %v", claimed, err)
	}
	if api.count("resources") != 0 || api.count("latest") != 1 {
		t.Fatalf("file list %d, newest %d", api.count("resources"), api.count("latest"))
	}
}

// TestWhatsOnChainRefusesAFileElsewhere: the file list is the source's
// answer; a file it names outside the API's own folder is never fetched.
func TestWhatsOnChainRefusesAFileElsewhere(t *testing.T) {
	p := testchain.Params(t)
	up := testchain.Open(t, p)
	hs := append([]chain.Header{p.Genesis}, testchain.Grow(t, up, p.Genesis, 0, 120, 1)...)
	var fetched atomic.Int32
	other := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { fetched.Add(1) }))
	defer other.Close()
	api := newWocServer(t, hs)
	for name, list := range map[string][]string{
		"another host":   {other.URL + "/v1/bsv/main/block/headers/0_4_headers.bin"},
		"another folder": {api.base() + "/block/0_4_headers.bin"},
		"a path":         {api.base() + "/block/headers/../x/0_4_headers.bin"},
	} {
		api.setList(func(string) []string { return list })
		tr := testchain.Open(t, p)
		_, err := (&WhatsOnChain{Pace: time.Millisecond}).sync(context.Background(), api.srv.Client(), api.base(), tr)
		if err == nil || !strings.Contains(err.Error(), "outside") {
			t.Fatalf("%s: got %v", name, err)
		}
		if tr.Tip().Height != 0 {
			t.Fatalf("%s: headers were taken", name)
		}
	}
	if n := fetched.Load(); n != 0 {
		t.Fatalf("another host was asked %d times", n)
	}
}

// TestWhatsOnChainRefusesAGap: a file list that leaves out heights above
// the tracker's tip is an error, said, and nothing past it is taken.
func TestWhatsOnChainRefusesAGap(t *testing.T) {
	p := testchain.Params(t)
	up := testchain.Open(t, p)
	hs := append([]chain.Header{p.Genesis}, testchain.Grow(t, up, p.Genesis, 0, 120, 1)...)
	api := newWocServer(t, hs)
	api.setList(func(base string) []string {
		return []string{base + "/block/headers/0_4_headers.bin", base + "/block/headers/10_14_headers.bin"}
	})
	tr := testchain.Open(t, p)
	_, err := (&WhatsOnChain{Pace: time.Millisecond}).sync(context.Background(), api.srv.Client(), api.base(), tr)
	if err == nil || !strings.Contains(err.Error(), "skips from height 5 to 10") {
		t.Fatalf("got %v", err)
	}
	if tr.Tip().Height != 4 {
		t.Fatalf("tip %d", tr.Tip().Height)
	}
}

func TestWocRange(t *testing.T) {
	for name, want := range map[string][3]uint32{
		"0_10000_headers.bin":       {0, 10000, 1},
		"976001_978000_headers.bin": {976001, 978000, 1},
		"latest":                    {0, 0, 0},
		"5_4_headers.bin":           {0, 0, 0},
		"a_4_headers.bin":           {0, 0, 0},
		"0_4.bin":                   {0, 0, 0},
	} {
		f, l, ok := wocRange(name)
		if f != want[0] || l != want[1] || ok != (want[2] == 1) {
			t.Fatalf("%s: %d %d %v", name, f, l, ok)
		}
	}
}

// TestWhatsOnChainWaitsWhenAskedTooOften: a file the API answers 429 for is
// asked again after a wait, and the catch-up goes on in the same round.
func TestWhatsOnChainWaitsWhenAskedTooOften(t *testing.T) {
	p := testchain.Params(t)
	up := testchain.Open(t, p)
	hs := append([]chain.Header{p.Genesis}, testchain.Grow(t, up, p.Genesis, 0, 120, 1)...)
	api := newWocServer(t, hs)
	api.busy = 3
	tr := testchain.Open(t, p)
	claimed, err := (&WhatsOnChain{Pace: time.Millisecond}).sync(context.Background(), api.srv.Client(), api.base(), tr)
	if err != nil || claimed != 120 || tr.Tip().Hash != hs[120].Hash() {
		t.Fatalf("claimed %d, tip %d, err %v", claimed, tr.Tip().Height, err)
	}
	if api.count("0_4_headers.bin") != 4 {
		t.Fatalf("the first file was asked %d times", api.count("0_4_headers.bin"))
	}

	// One that keeps answering 429 is given up after six more tries, and
	// said.
	api.busy = 100
	tr = testchain.Open(t, p)
	_, err = (&WhatsOnChain{Pace: time.Microsecond}).sync(context.Background(), api.srv.Client(), api.base(), tr)
	if err == nil || !strings.Contains(err.Error(), "status 429") {
		t.Fatalf("got %v", err)
	}
}

// files is how many listed files the server was asked for.
func (w *wocServer) files() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	n := 0
	for name, c := range w.asked {
		if _, _, ok := wocRange(name); ok {
			n += c
		}
	}
	return n
}

// TestWhatsOnChainCatchUpIsBounded: a file list longer than the heights
// the tracker can be missing is read up to the bound only, in files and in
// bytes.
func TestWhatsOnChainCatchUpIsBounded(t *testing.T) {
	p := testchain.Params(t)
	up := testchain.Open(t, p)
	hs := append([]chain.Header{p.Genesis}, testchain.Grow(t, up, p.Genesis, 0, 250, 1)...)
	// Ten blocks' time after the tracker's tip (genesis): at most
	// 4*10+4000 headers are missing, 2 files of 2000 and 8 more.
	at := func() time.Time { return time.Unix(testchain.T0+10*600, 0) }

	api := newWocServer(t, hs)
	tr := testchain.Open(t, p)
	_, err := (&WhatsOnChain{Pace: time.Microsecond, now: at}).sync(context.Background(), api.srv.Client(), api.base(), tr)
	if err == nil || !strings.Contains(err.Error(), "more than 10 files") {
		t.Fatalf("got %v", err)
	}
	if api.files() != 10 || tr.Tip().Height != 49 {
		t.Fatalf("%d files read, tip %d", api.files(), tr.Tip().Height)
	}

	// One file larger than the whole budget, (4040+2000)*80 bytes, is cut
	// off at the budget.
	api = newWocServer(t, hs)
	api.fat = 600_000
	tr = testchain.Open(t, p)
	_, err = (&WhatsOnChain{Pace: time.Microsecond, now: at}).sync(context.Background(), api.srv.Client(), api.base(), tr)
	if err == nil || !strings.Contains(err.Error(), "answer over 483200 bytes") {
		t.Fatalf("got %v", err)
	}
	if api.files() != 1 {
		t.Fatalf("%d files read", api.files())
	}
}

// TestWhatsOnChainFailedCatchUpBacksOff: a tracker on a branch deeper than
// the newest headers reach, which the files do not bring back, asks for
// the file list again after a minute, then two, not at every poll.
func TestWhatsOnChainFailedCatchUpBacksOff(t *testing.T) {
	p := testchain.Params(t)
	up := testchain.Open(t, p)
	hs := append([]chain.Header{p.Genesis}, testchain.Grow(t, up, p.Genesis, 0, 150, 1)...)
	api := newWocServer(t, hs)
	tr := testchain.Open(t, p)
	testchain.Grow(t, tr, p.Genesis, 0, 200, 2)

	now := time.Unix(testchain.T0+201*600, 0)
	w := &WhatsOnChain{Pace: time.Microsecond, now: func() time.Time { return now }}
	poll := func(want int) {
		t.Helper()
		if _, err := w.sync(context.Background(), api.srv.Client(), api.base(), tr); err == nil {
			t.Fatal("a branch that does not connect was accepted")
		}
		if got := api.count("resources"); got != want {
			t.Fatalf("the file list was asked %d times, want %d", got, want)
		}
	}
	poll(1)
	poll(1)
	now = now.Add(61 * time.Second)
	poll(2)
	now = now.Add(61 * time.Second)
	poll(2)
	now = now.Add(60 * time.Second)
	poll(3)
	// Five polls for the newest headers, and the newest file of each of
	// the three catch-ups.
	if api.count("latest") != 8 {
		t.Fatalf("the newest headers were asked %d times", api.count("latest"))
	}
	if tr.Tip().Height != 200 {
		t.Fatalf("tip %d", tr.Tip().Height)
	}
}
