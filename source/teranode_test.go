package source

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lightwebinc/bheader/chain"
	"github.com/lightwebinc/bheader/internal/testchain"
)

// teranodeServer serves a chain the way a Teranode asset service does: its
// best header as JSON, and the headers from the common ancestor of a block
// locator up to a hash, oldest first, the ancestor included, at most n of
// them (100 when n is not given), 400 above max.
type teranodeServer struct {
	mu    sync.Mutex
	chain []chain.Header // from genesis
	max   int
	asked int
	srv   *httptest.Server
}

func newTeranodeServer(t *testing.T, hs []chain.Header) *teranodeServer {
	s := &teranodeServer{chain: hs, max: 10000}
	s.srv = httptest.NewServer(http.HandlerFunc(s.serve))
	t.Cleanup(s.srv.Close)
	return s
}

func (s *teranodeServer) base() string { return s.srv.URL + "/api/v1" }

func (s *teranodeServer) set(hs []chain.Header) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.chain = hs
}

func (s *teranodeServer) find(hash string) int {
	for i, h := range s.chain {
		if h.Hash().String() == hash {
			return i
		}
	}
	return -1
}

func (s *teranodeServer) serve(rw http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	path := strings.TrimPrefix(r.URL.Path, "/api/v1/")
	if path == "bestblockheader/json" {
		last := len(s.chain) - 1
		_ = json.NewEncoder(rw).Encode(map[string]any{"hash": s.chain[last].Hash().String(), "height": last})
		return
	}
	target, ok := strings.CutPrefix(path, "headers_from_common_ancestor/")
	if !ok {
		http.NotFound(rw, r)
		return
	}
	s.asked++
	loc := r.URL.Query().Get("block_locator_hashes")
	if loc == "" || len(loc)%64 != 0 {
		http.Error(rw, `{"message":"INVALID_ARGUMENT"}`, http.StatusBadRequest)
		return
	}
	n := 100
	if v := r.URL.Query().Get("n"); v != "" {
		n, _ = strconv.Atoi(v)
	}
	if n > s.max {
		http.Error(rw, `{"message":"INVALID_ARGUMENT"}`, http.StatusBadRequest)
		return
	}
	end := s.find(target)
	from := -1
	for i := 0; i < len(loc); i += 64 {
		if at := s.find(loc[i : i+64]); at >= 0 {
			from = at
			break
		}
	}
	if end < 0 || from < 0 {
		http.Error(rw, `{"message":"NOT_FOUND"}`, http.StatusNotFound)
		return
	}
	for i := from; i <= end && i < from+n; i++ {
		_, _ = rw.Write(s.chain[i][:])
	}
}

// TestTeranodeCatchesUpAndFollows: a tracker with nothing reads the node's
// chain in batches, then learns each new tip.
func TestTeranodeCatchesUpAndFollows(t *testing.T) {
	p := testchain.Params(t)
	up := testchain.Open(t, p)
	hs := append([]chain.Header{p.Genesis}, testchain.Grow(t, up, p.Genesis, 0, 250, 1)...)
	node := newTeranodeServer(t, hs)

	tr := testchain.Open(t, p)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	src := &Teranode{Base: node.base(), Poll: 20 * time.Millisecond, Batch: 64}
	go func() { _ = src.Run(ctx, tr) }()
	until(t, "catch up", func() bool { return tr.Tip().Hash == hs[250].Hash() })
	until(t, "the claimed height", func() bool { return tr.Stats().Sources["teranode"].Claimed == 250 })

	next := testchain.Grow(t, up, hs[250], 250, 1, 1)[0]
	node.set(append(hs, next))
	until(t, "the new tip", func() bool { return tr.Tip().Hash == next.Hash() })
	if st := tr.Stats().Sources["teranode"]; st.Err != "" {
		t.Fatalf("source error %q", st.Err)
	}
}

// TestTeranodeFollowsAReorg: a node that moves to a branch with more work
// moves the tracker to it, from the common ancestor its locator finds.
func TestTeranodeFollowsAReorg(t *testing.T) {
	p := testchain.Params(t)
	tr := testchain.Open(t, p)
	testchain.Grow(t, tr, p.Genesis, 0, 40, 1)

	side := testchain.Open(t, p)
	base := append([]chain.Header{p.Genesis}, testchain.Grow(t, side, p.Genesis, 0, 30, 1)...)
	branch := testchain.Grow(t, side, base[30], 30, 20, 2)
	node := newTeranodeServer(t, append(base, branch...))

	claimed, err := (&Teranode{}).sync(context.Background(), node.srv.Client(), node.base(), tr)
	if err != nil || claimed != 50 {
		t.Fatalf("claimed %d, err %v", claimed, err)
	}
	if tr.Tip().Hash != branch[19].Hash() {
		t.Fatalf("tip %d, want the branch's 50", tr.Tip().Height)
	}
}

// TestTeranodeHalvesARefusedCount: a node that refuses the count is asked
// for half until it answers.
func TestTeranodeHalvesARefusedCount(t *testing.T) {
	p := testchain.Params(t)
	up := testchain.Open(t, p)
	hs := append([]chain.Header{p.Genesis}, testchain.Grow(t, up, p.Genesis, 0, 300, 1)...)
	node := newTeranodeServer(t, hs)
	node.max = 150

	tr := testchain.Open(t, p)
	claimed, err := (&Teranode{Batch: 1000}).sync(context.Background(), node.srv.Client(), node.base(), tr)
	if err != nil || claimed != 300 || tr.Tip().Hash != hs[300].Hash() {
		t.Fatalf("claimed %d, tip %d, err %v", claimed, tr.Tip().Height, err)
	}
}

// TestTeranodeAtTheTipAsksForNothing: a tracker that holds the node's best
// header asks only for that.
func TestTeranodeAtTheTipAsksForNothing(t *testing.T) {
	p := testchain.Params(t)
	tr := testchain.Open(t, p)
	hs := append([]chain.Header{p.Genesis}, testchain.Grow(t, tr, p.Genesis, 0, 20, 1)...)
	node := newTeranodeServer(t, hs)
	if _, err := (&Teranode{}).sync(context.Background(), node.srv.Client(), node.base(), tr); err != nil {
		t.Fatal(err)
	}
	if node.asked != 0 {
		t.Fatalf("asked for headers %d times", node.asked)
	}
}

// TestLocatorEndsAtGenesis: the locator names the newest headers, then
// thins out, and always ends at genesis.
func TestLocatorEndsAtGenesis(t *testing.T) {
	p := testchain.Params(t)
	tr := testchain.Open(t, p)
	testchain.Grow(t, tr, p.Genesis, 0, 100, 1)
	loc := locator(tr)
	if len(loc)%64 != 0 || !strings.HasSuffix(loc, p.Genesis.Hash().String()) || !strings.HasPrefix(loc, tr.Tip().Hash.String()) {
		t.Fatalf("locator of %d hashes", len(loc)/64)
	}
	if n := len(loc) / 64; n < 12 || n > 20 {
		t.Fatalf("locator of %d hashes", n)
	}
}

// TestTeranodeFollowsAForkLongerThanOneAnswer: a node on a fork that leaves
// the tracker's chain 2,500 headers back and runs 2,600 past it moves the
// tracker to it, though no single answer reaches the fork's tip: each
// request reads on from the last header of the previous answer.
func TestTeranodeFollowsAForkLongerThanOneAnswer(t *testing.T) {
	p := testchain.Params(t)
	tr := testchain.Open(t, p)
	ours := append([]chain.Header{p.Genesis}, testchain.Grow(t, tr, p.Genesis, 0, 3000, 1)...)

	side := testchain.Open(t, p)
	for _, h := range ours[1:501] {
		if _, err := side.Offer(h, "test"); err != nil {
			t.Fatal(err)
		}
	}
	fork := testchain.Grow(t, side, ours[500], 500, 2600, 2)
	node := newTeranodeServer(t, append(append([]chain.Header{}, ours[:501]...), fork...))

	claimed, err := (&Teranode{}).sync(context.Background(), node.srv.Client(), node.base(), tr)
	if err != nil || claimed != 3100 {
		t.Fatalf("claimed %d, err %v", claimed, err)
	}
	if tr.Tip().Hash != fork[2599].Hash() {
		t.Fatalf("tip %d, want the fork's 3100", tr.Tip().Height)
	}
	if node.asked < 2 {
		t.Fatalf("asked %d times: the fork fits one answer, the test proves nothing", node.asked)
	}
}

// TestTeranodeOnAWeakerBranchIsQuiet: a node whose best header the tracker
// keeps on a branch with less work is not an error, and is not asked again.
func TestTeranodeOnAWeakerBranchIsQuiet(t *testing.T) {
	p := testchain.Params(t)
	tr := testchain.Open(t, p)
	ours := append([]chain.Header{p.Genesis}, testchain.Grow(t, tr, p.Genesis, 0, 40, 1)...)

	side := testchain.Open(t, p)
	for _, h := range ours[1:31] {
		if _, err := side.Offer(h, "test"); err != nil {
			t.Fatal(err)
		}
	}
	weak := testchain.Grow(t, side, ours[30], 30, 5, 2)
	node := newTeranodeServer(t, append(append([]chain.Header{}, ours[:31]...), weak...))

	src := &Teranode{}
	for i := 0; i < 2; i++ {
		if _, err := src.sync(context.Background(), node.srv.Client(), node.base(), tr); err != nil {
			t.Fatalf("poll %d: %v", i, err)
		}
	}
	if tr.Tip().Hash != ours[40].Hash() {
		t.Fatalf("tip %d: the weaker branch was taken", tr.Tip().Height)
	}
	if !tr.Holds(weak[4].Hash()) || !tr.Holds(ours[40].Hash()) || tr.Holds(chain.Hash{1}) {
		t.Fatal("Holds: a branch header, a best-chain header, an unknown hash")
	}
	if node.asked != 1 {
		t.Fatalf("asked for headers %d times over two polls, want 1", node.asked)
	}
}
