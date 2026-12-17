package source

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/lightwebinc/bheader/api"
	"github.com/lightwebinc/bheader/chain"
	"github.com/lightwebinc/bheader/internal/testchain"
)

func until(t *testing.T, what string, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out: %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestFollow: a tracker follows another's chaintracks routes: it catches
// up, takes a new tip from the stream without waiting for its poll, and
// follows a reorganization.
func TestFollow(t *testing.T) {
	p := testchain.Params(t)
	up := testchain.Open(t, p)
	hs := testchain.Grow(t, up, p.Genesis, 0, 25, 1)
	srv := httptest.NewServer((&api.Server{Tracker: up}).Handler())
	defer srv.Close()

	down := testchain.Open(t, p)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	src := &Chaintracks{Label: "up", Base: srv.URL + "/chaintracks/v2", Poll: time.Hour, Batch: 10}
	go func() { _ = src.Run(ctx, down) }()
	until(t, "catch up", func() bool { return down.Tip().Hash == hs[24].Hash() })
	until(t, "the source's claimed height", func() bool { return down.Stats().Sources["up"].Claimed == 25 })

	// A new tip arrives by the stream: the poll is an hour away.
	h26 := testchain.Grow(t, up, hs[24], 25, 1, 1)[0]
	until(t, "the stream's tip", func() bool { return down.Tip().Hash == h26.Hash() })

	// The service's chain changes from height 23; the follower asks from
	// further back until the branch connects.
	b := hs[22]
	for i := uint32(0); i < 5; i++ {
		b = testchain.Mine(t, b.Hash(), testchain.T0+(24+i)*600, testchain.Easy, 2)
		if _, err := up.Offer(b, "other"); err != nil {
			t.Fatal(err)
		}
	}
	if up.Tip().Hash != b.Hash() || up.Tip().Height != 28 {
		t.Fatal("the service did not reorganize")
	}
	until(t, "the reorganization", func() bool { return down.Tip().Hash == b.Hash() })
	if st := down.Stats(); st.Reorgs != 1 || st.Sources["up"].Err != "" {
		t.Fatalf("reorgs %d, source error %q", st.Reorgs, st.Sources["up"].Err)
	}
}

// TestALiarIsCountedAndNeverStored: two sources of different kinds, one
// lying. The lie is refused and counted against the liar, nothing of it is
// stored, and the honest source brings the tracker to the tip.
func TestALiarIsCountedAndNeverStored(t *testing.T) {
	p := testchain.Params(t)
	p.MinBits = testchain.Easy
	honest := testchain.Open(t, p)
	hs := testchain.Grow(t, honest, p.Genesis, 0, 12, 1)

	// The liar serves the real chain to height 5, then a header that links
	// and does not carry its work, then more on top of that.
	target, _ := chain.Target(testchain.Easy)
	forged := testchain.Mine(t, hs[4].Hash(), testchain.T0+6*600, testchain.Easy, 9)
	for n := uint32(0); ; n++ {
		binary.LittleEndian.PutUint32(forged[76:80], n)
		if !chain.Meets(forged.Hash(), target) {
			break
		}
	}
	lies := [][]byte{}
	for _, h := range hs[:5] {
		lies = append(lies, h[:])
	}
	lies = append(lies, forged[:])
	on := testchain.Mine(t, forged.Hash(), testchain.T0+7*600, testchain.Easy, 9)
	lies = append(lies, on[:])
	liar := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/height"):
			_ = json.NewEncoder(w).Encode(map[string]any{"height": 900})
		case strings.HasSuffix(r.URL.Path, "/headers"):
			from, _ := strconv.Atoi(r.URL.Query().Get("height"))
			for i := from - 1; i >= 0 && i < len(lies); i++ {
				_, _ = w.Write(lies[i])
			}
		default:
			http.NotFound(w, r)
		}
	}))
	defer liar.Close()

	// The honest source is a bulk folder: an index and one file.
	var file []byte
	file = append(file, p.Genesis[:]...)
	for _, h := range hs {
		file = append(file, h[:]...)
	}
	bulk := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/labNetBlockHeaders.json":
			_ = json.NewEncoder(w).Encode(map[string]any{"files": []map[string]any{{"fileName": "lab_0.headers", "firstHeight": 0, "count": 13}}})
		case "/lab_0.headers":
			_, _ = w.Write(file)
		default:
			http.NotFound(w, r)
		}
	}))
	defer bulk.Close()

	tr := testchain.Open(t, p)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = (&Chaintracks{Label: "liar", Base: liar.URL, Poll: 50 * time.Millisecond}).Run(ctx, tr) }()
	until(t, "the lie is refused", func() bool { return tr.Stats().Sources["liar"].Refused["work"] >= 1 })
	if tr.Tip().Height != 5 {
		t.Fatalf("tip %d: the forged header or what follows it was stored", tr.Tip().Height)
	}
	if _, ok := tr.ByHash(forged.Hash()); ok {
		t.Fatal("the forged header is held")
	}
	if err := (&Bulk{Base: bulk.URL}).Run(ctx, tr); err != nil {
		t.Fatal(err)
	}
	if tr.Tip().Hash != hs[11].Hash() {
		t.Fatalf("tip %d after the honest source", tr.Tip().Height)
	}
	st := tr.Stats()
	if st.Sources["bulk"].Extended != 7 || st.Sources["bulk"].Err != "" {
		t.Fatalf("bulk %+v", st.Sources["bulk"])
	}
	until(t, "the liar's error is shown", func() bool { return strings.Contains(tr.Stats().Sources["liar"].Err, "refused (work)") })
	if l := tr.Stats().Sources["liar"]; l.Claimed != 900 || l.Extended != 5 {
		t.Fatalf("liar %+v", l)
	}

	// Run again: nothing to do, nothing refused.
	if err := (&Bulk{Base: bulk.URL}).Run(ctx, tr); err != nil {
		t.Fatal(err)
	}
}

func TestBulkRefusesABadIndex(t *testing.T) {
	p := testchain.Params(t)
	for name, index := range map[string]any{
		"a gap":         map[string]any{"files": []map[string]any{{"fileName": "a", "firstHeight": 10, "count": 5}}},
		"a path":        map[string]any{"files": []map[string]any{{"fileName": "../a", "firstHeight": 0, "count": 5}}},
		"a short file":  map[string]any{"files": []map[string]any{{"fileName": "empty", "firstHeight": 0, "count": 5}}},
		"not an object": "x",
	} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/labNetBlockHeaders.json" {
				_ = json.NewEncoder(w).Encode(index)
			}
		}))
		tr := testchain.Open(t, p)
		if err := (&Bulk{Base: srv.URL}).Run(context.Background(), tr); err == nil {
			t.Fatalf("%s: accepted", name)
		}
		if tr.Stats().Sources["bulk"].Err == "" {
			t.Fatalf("%s: the error is not shown", name)
		}
		srv.Close()
	}
}

// TestFollowerLeavesAnotherChain: a tracker that was fed another chain
// below a checkpoint, and holds more of it than the real one, is brought
// back by an honest service: the follower asks from further back until the
// real chain connects, and the tracker takes it at the checkpoint.
func TestFollowerLeavesAnotherChain(t *testing.T) {
	p := testchain.Params(t)
	up := testchain.Open(t, p)
	hs := testchain.Grow(t, up, p.Genesis, 0, 12, 1)
	srv := httptest.NewServer((&api.Server{Tracker: up}).Handler())
	defer srv.Close()

	p2 := *p
	p2.Checkpoints = []chain.Checkpoint{{Height: 10, Hash: hs[9].Hash()}}
	down := testchain.Open(t, &p2)
	for _, h := range hs[:4] {
		if _, err := down.Offer(h, "test"); err != nil {
			t.Fatal(err)
		}
	}
	l := hs[3]
	for i := uint32(5); i <= 8; i++ {
		l = testchain.Mine(t, l.Hash(), testchain.T0+i*600, testchain.Easy, 9)
		if _, err := down.Offer(l, "liar"); err != nil {
			t.Fatal(err)
		}
	}
	if down.Tip().Height != 8 || down.Ready() {
		t.Fatal("the tracker should hold the other chain, below the checkpoint")
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		_ = (&Chaintracks{Label: "up", Base: srv.URL + "/chaintracks/v2", Poll: time.Hour, Batch: 3}).Run(ctx, down)
	}()
	until(t, "the real chain", func() bool { return down.Ready() && down.Tip().Hash == hs[11].Hash() })
	if _, held := down.ByHash(l.Hash()); held {
		t.Fatal("the other chain is still answered")
	}
}

// TestAServiceWithNothingNewEnds: a service that answers every request with
// headers the tracker holds is asked a bounded number of times, and what it
// did is said.
func TestAServiceWithNothingNewEnds(t *testing.T) {
	p := testchain.Params(t)
	tr := testchain.Open(t, p)
	hs := testchain.Grow(t, tr, p.Genesis, 0, 3, 1)
	asked := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasSuffix(r.URL.Path, "/headers") {
			http.NotFound(w, r)
			return
		}
		asked++
		for _, h := range hs {
			_, _ = w.Write(h[:])
		}
	}))
	defer srv.Close()
	done := make(chan error, 1)
	go func() {
		_, err := (&Chaintracks{Batch: 3}).sync(context.Background(), srv.Client(), srv.URL, tr)
		done <- err
	}()
	select {
	case err := <-done:
		if err == nil || !strings.Contains(err.Error(), "answered height 4 with the header at height 1") {
			t.Fatalf("got %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the follower did not stop asking")
	}
	if asked != 1 {
		t.Fatalf("asked %d times", asked)
	}
}

// TestFollowerGoesOnPastHeadersAlreadyHeld: an answer of headers another
// source brought first does not end the round: the follower asks on and
// takes what comes after them.
func TestFollowerGoesOnPastHeadersAlreadyHeld(t *testing.T) {
	p := testchain.Params(t)
	up := testchain.Open(t, p)
	hs := testchain.Grow(t, up, p.Genesis, 0, 9, 1)
	down := testchain.Open(t, p)
	inner := (&api.Server{Tracker: up}).Handler()
	first := true
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Between the follower's reading of its tip and this answer,
		// another source brings the same three headers.
		if strings.HasSuffix(r.URL.Path, "/headers") && first {
			first = false
			for _, h := range hs[:3] {
				if _, err := down.Offer(h, "other"); err != nil {
					t.Error(err)
				}
			}
		}
		inner.ServeHTTP(w, r)
	}))
	defer srv.Close()
	if _, err := (&Chaintracks{Batch: 3}).sync(context.Background(), srv.Client(), srv.URL+"/chaintracks/v2", down); err != nil {
		t.Fatal(err)
	}
	if down.Tip().Hash != hs[8].Hash() {
		t.Fatalf("tip %d: the follower stopped at headers it already held", down.Tip().Height)
	}
}

// TestAFollowerSkipsWhatAnotherSourceBrought: a tracker that another
// source (the bulk files) brings to the tip while a follower walks up from
// below is not walked through header by header: the follower asks on from
// the tip. Seen on mainnet: each chaintracks source of an empty tracker
// asked for the whole chain, 1,000 headers a request, after the bulk files
// had brought every one.
func TestAFollowerSkipsWhatAnotherSourceBrought(t *testing.T) {
	p := testchain.Params(t)
	up := testchain.Open(t, p)
	hs := testchain.Grow(t, up, p.Genesis, 0, 40, 1)
	down := testchain.Open(t, p)
	inner := (&api.Server{Tracker: up}).Handler()
	asked := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/headers") {
			asked++
			// While the first answer is on its way, the bulk files bring
			// the whole chain.
			if asked == 1 {
				for _, h := range hs {
					if _, err := down.Offer(h, "bulk"); err != nil {
						t.Error(err)
					}
				}
			}
		}
		inner.ServeHTTP(w, r)
	}))
	defer srv.Close()
	claimed, err := (&Chaintracks{Batch: 4}).sync(context.Background(), srv.Client(), srv.URL+"/chaintracks/v2", down)
	if err != nil || claimed != 40 || down.Tip().Hash != hs[39].Hash() {
		t.Fatalf("claimed %d, tip %d, err %v", claimed, down.Tip().Height, err)
	}
	if asked != 1 {
		t.Fatalf("asked for headers %d times; want 1, then on from the tip", asked)
	}
}

// TestFollowAServiceWithItsOwnLimits: a chaintracks service that refuses a
// count past its own limit and answers /height inside a {"status", "value"}
// envelope is followed all the same: the follower asks for less, keeps the
// count the service took, and reads the height the service claims.
func TestFollowAServiceWithItsOwnLimits(t *testing.T) {
	p := testchain.Params(t)
	up := testchain.Open(t, p)
	hs := testchain.Grow(t, up, p.Genesis, 0, 700, 1)
	inner := (&api.Server{Tracker: up}).Handler()
	var refused, largest int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch strings.TrimPrefix(r.URL.Path, "/chaintracks/v2") {
		case "/headers":
			n, _ := strconv.Atoi(r.URL.Query().Get("count"))
			if n > 300 {
				refused++
				http.Error(w, `{"status":"error","code":"ERR_INVALID_PARAMETER"}`, http.StatusBadRequest)
				return
			}
			largest = max(largest, n)
		case "/height":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "success", "value": map[string]uint32{"height": up.Tip().Height}})
			return
		}
		inner.ServeHTTP(w, r)
	}))
	defer srv.Close()

	down := testchain.Open(t, p)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	src := &Chaintracks{Label: "up", Base: srv.URL + "/chaintracks/v2", Poll: 20 * time.Millisecond}
	done := make(chan struct{})
	go func() { _ = src.Run(ctx, down); close(done) }()
	until(t, "catch up", func() bool { return down.Tip().Hash == hs[699].Hash() })
	until(t, "the claimed height", func() bool { return down.Stats().Sources["up"].Claimed == 700 })
	if st := down.Stats().Sources["up"]; st.Err != "" {
		t.Fatalf("source error %q", st.Err)
	}
	cancel()
	<-done
	// 2000, 1000 and 500 are refused once each; 250 is taken and kept.
	if refused != 3 || largest != 250 || src.took != 250 {
		t.Fatalf("refused %d requests, largest count taken %d; want 3 and 250", refused, largest)
	}
}

// TestARefusalBelowTheFloorStands: a service that refuses every count is
// not asked for ever smaller ones: the refusal is the source's error.
func TestARefusalBelowTheFloorStands(t *testing.T) {
	p := testchain.Params(t)
	var asked []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/headers") {
			asked = append(asked, r.URL.Query().Get("count"))
		}
		http.Error(w, "no", http.StatusBadRequest)
	}))
	defer srv.Close()
	down := testchain.Open(t, p)
	src := &Chaintracks{Base: srv.URL}
	_, err := src.sync(context.Background(), srv.Client(), srv.URL, down)
	if err == nil || !strings.Contains(err.Error(), "status 400") {
		t.Fatalf("err = %v, want the status", err)
	}
	if got := strings.Join(asked, ","); got != "2000,1000,500,250,125,100" {
		t.Fatalf("counts asked: %s", got)
	}
}

// TestTheCountGrowsBack: a refusal is not for ever. After Regrow the
// follower asks for the full count again, so a service that refused once
// (or raised its limit) is not left on small requests.
func TestTheCountGrowsBack(t *testing.T) {
	p := testchain.Params(t)
	up := testchain.Open(t, p)
	hs := testchain.Grow(t, up, p.Genesis, 0, 30, 1)
	inner := (&api.Server{Tracker: up}).Handler()
	limit := 300
	var asked []int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/headers") {
			n, _ := strconv.Atoi(r.URL.Query().Get("count"))
			asked = append(asked, n)
			if n > limit {
				http.Error(w, "too many", http.StatusBadRequest)
				return
			}
		}
		inner.ServeHTTP(w, r)
	}))
	defer srv.Close()
	down := testchain.Open(t, p)
	src := &Chaintracks{Base: srv.URL + "/chaintracks/v2", Regrow: time.Hour}
	ctx := context.Background()
	if _, err := src.sync(ctx, srv.Client(), src.Base, down); err != nil || down.Tip().Hash != hs[29].Hash() {
		t.Fatalf("first round: err %v", err)
	}
	// Inside Regrow the smaller count is kept: no refused request.
	more := testchain.Grow(t, up, hs[29], 30, 1, 1)
	asked = nil
	if _, err := src.sync(ctx, srv.Client(), src.Base, down); err != nil || down.Tip().Hash != more[0].Hash() {
		t.Fatalf("second round: err %v", err)
	}
	if len(asked) == 0 || asked[0] != 250 {
		t.Fatalf("inside Regrow the follower asked %v, want 250 first", asked)
	}
	// Past Regrow, with the limit gone, the full count is asked and kept.
	limit = 1 << 30
	src.tookAt = time.Now().Add(-2 * time.Hour)
	testchain.Grow(t, up, more[0], 31, 1, 1)
	asked = nil
	if _, err := src.sync(ctx, srv.Client(), src.Base, down); err != nil {
		t.Fatal(err)
	}
	if len(asked) == 0 || asked[0] != 2000 || src.took != 0 {
		t.Fatalf("past Regrow the follower asked %v (took %d), want 2000 first and nothing kept", asked, src.took)
	}
}

// TestACaughtUpFollowerAsksForNoHeaders: when the service claims a height
// the tracker already holds, a round is the one /height request.
func TestACaughtUpFollowerAsksForNoHeaders(t *testing.T) {
	p := testchain.Params(t)
	up := testchain.Open(t, p)
	hs := testchain.Grow(t, up, p.Genesis, 0, 5, 1)
	inner := (&api.Server{Tracker: up}).Handler()
	var paths []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		paths = append(paths, strings.TrimPrefix(r.URL.Path, "/chaintracks/v2"))
		inner.ServeHTTP(w, r)
	}))
	defer srv.Close()
	down := testchain.Open(t, p)
	src := &Chaintracks{Base: srv.URL + "/chaintracks/v2"}
	ctx := context.Background()
	if _, err := src.sync(ctx, srv.Client(), src.Base, down); err != nil || down.Tip().Hash != hs[4].Hash() {
		t.Fatalf("catch up: err %v", err)
	}
	paths = nil
	claimed, err := src.sync(ctx, srv.Client(), src.Base, down)
	if err != nil || claimed != 5 {
		t.Fatalf("claimed %d, err %v", claimed, err)
	}
	if strings.Join(paths, ",") != "/height" {
		t.Fatalf("a caught-up round asked %v, want /height alone", paths)
	}
	// A new header is still fetched.
	h6 := testchain.Grow(t, up, hs[4], 5, 1, 1)[0]
	if _, err := src.sync(ctx, srv.Client(), src.Base, down); err != nil || down.Tip().Hash != h6.Hash() {
		t.Fatalf("the next header was not followed: err %v", err)
	}
}

// TestClaimedHeightForms: the forms of a /height answer.
func TestClaimedHeightForms(t *testing.T) {
	for in, want := range map[string]uint32{
		`{"height":7}`: 7,
		`{"status":"success","value":{"height":8}}`:  8,
		`{"status":"success","value":9}`:             9,
		`{"status":"success","value":"10"}`:          0,
		`{"status":"error","code":"x","value":null}`: 0,
		`{"status":"success","value":[1]}`:           0,
		`{"status":"success","value":{"height":-1}}`: 0,
		`not json`: 0,
		`{}`:       0,
	} {
		if got := claimedHeight([]byte(in)); got != want {
			t.Errorf("claimedHeight(%s) = %d, want %d", in, got, want)
		}
	}
}
