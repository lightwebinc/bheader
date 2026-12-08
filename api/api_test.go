package api

import (
	"bufio"
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/lightwebinc/bheader/chain"
	"github.com/lightwebinc/bheader/internal/testchain"
	"github.com/lightwebinc/bheader/tracker"
)

func serve(t *testing.T, tr *tracker.Tracker, cors string) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer((&Server{Tracker: tr, CORS: cors, Version: "test"}).Handler())
	t.Cleanup(srv.Close)
	return srv
}

func getJSON(t *testing.T, url string, want int) map[string]any {
	t.Helper()
	resp, err := http.Get(url) //nolint:noctx,gosec // a test server
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != want {
		t.Fatalf("%s: status %d, want %d: %s", url, resp.StatusCode, want, body)
	}
	var v map[string]any
	if len(body) > 0 && body[0] == '{' {
		if err := json.Unmarshal(body, &v); err != nil {
			t.Fatalf("%s: %v", url, err)
		}
	}
	return v
}

func getBytes(t *testing.T, url string) ([]byte, http.Header) {
	t.Helper()
	resp, err := http.Get(url) //nolint:noctx,gosec // a test server
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("%s: status %d", url, resp.StatusCode)
	}
	return body, resp.Header
}

func TestNative(t *testing.T) {
	p := testchain.Params(t)
	tr := testchain.Open(t, p)
	hs := testchain.Grow(t, tr, p.Genesis, 0, 5, 1)
	srv := serve(t, tr, "")
	tip := hs[4]

	// The exact fields the consumers that exist read.
	if v := getJSON(t, srv.URL+"/v1/tip", 200); v["hash"] != tip.Hash().String() || v["height"] != float64(5) || v["known"] != true || len(v) != 3 {
		t.Fatalf("tip %v", v)
	}
	if v := getJSON(t, srv.URL+"/v1/root/3", 200); v["merkleRoot"] != hs[2].Root().String() || v["height"] != float64(3) || v["known"] != true {
		t.Fatalf("root %v", v)
	}
	if v := getJSON(t, srv.URL+"/v1/root/99", 404); v["height"] != float64(99) || len(v) != 1 {
		t.Fatalf("unknown root %v", v)
	}
	getJSON(t, srv.URL+"/v1/root/x", 400)
	v := getJSON(t, srv.URL+"/v1/header/"+hs[1].Hash().String(), 200)
	if v["height"] != float64(2) || v["merkleRoot"] != hs[1].Root().String() || v["header"] != hex.EncodeToString(hs[1][:]) {
		t.Fatalf("header %v", v)
	}
	unknown := strings.Repeat("0", 63) + "1"
	if v := getJSON(t, srv.URL+"/v1/header/"+unknown, 404); v["hash"] != unknown {
		t.Fatalf("unknown header %v", v)
	}
	getJSON(t, srv.URL+"/v1/header/zz", 400)
	if v := getJSON(t, srv.URL+"/v1/header/height/4", 200); v["hash"] != hs[3].Hash().String() {
		t.Fatalf("by height %v", v)
	}
	getJSON(t, srv.URL+"/v1/header/height/77", 404)
	if v := getJSON(t, srv.URL+"/v1/sources", 200); v["network"] != "lab" || v["sources"].(map[string]any)["test"].(map[string]any)["extended"] != float64(5) {
		t.Fatalf("sources %v", v)
	}
	if v := getJSON(t, srv.URL+"/healthz", 200); v["ready"] != true || v["version"] != "test" {
		t.Fatalf("health %v", v)
	}
	body, _ := getBytes(t, srv.URL+"/metrics")
	for _, want := range []string{"bheader_ready 1\n", "bheader_tip_height 5\n", `bheader_source_headers_total{source="test",result="extended"} 5`, `result="refused_work"} 0`} {
		if !strings.Contains(string(body), want) {
			t.Fatalf("metrics lack %q:\n%s", want, body)
		}
	}
}

func TestChaintracks(t *testing.T) {
	p := testchain.Params(t)
	tr := testchain.Open(t, p)
	hs := testchain.Grow(t, tr, p.Genesis, 0, 5, 1)
	srv := serve(t, tr, "")
	for _, prefix := range []string{"/chaintracks/v2", "/v2", "/chaintracks"} {
		base := srv.URL + prefix
		if v := getJSON(t, base+"/height", 200); v["height"] != float64(5) {
			t.Fatalf("%s height %v", prefix, v)
		}
		if v := getJSON(t, base+"/network", 200); v["network"] != "lab" {
			t.Fatalf("%s network %v", prefix, v)
		}
		h := hs[2]
		want := map[string]any{
			"version": float64(1), "previousHash": h.Prev().String(), "merkleRoot": h.Root().String(), "time": float64(h.Time()),
			"bits": float64(h.Bits()), "nonce": float64(h.Nonce()), "height": float64(3), "hash": h.Hash().String(),
		}
		for _, url := range []string{base + "/header/height/3", base + "/header/hash/" + h.Hash().String()} {
			v := getJSON(t, url, 200)
			for k, w := range want {
				if v[k] != w {
					t.Fatalf("%s: %s is %v, want %v", url, k, v[k], w)
				}
			}
			if len(v) != len(want) {
				t.Fatalf("%s: %v", url, v)
			}
		}
		if v := getJSON(t, base+"/tip", 200); v["hash"] != hs[4].Hash().String() {
			t.Fatalf("tip %v", v)
		}
		getJSON(t, base+"/header/height/9", 404)
		getJSON(t, base+"/header/height/x", 400)
		getJSON(t, base+"/header/hash/"+strings.Repeat("0", 64), 404)
		getJSON(t, base+"/headers?height=1", 400)

		// The binary twins carry the 80 bytes, and the height in a header.
		for _, url := range []string{base + "/header/height/3.bin", base + "/header/hash/" + h.Hash().String() + ".bin"} {
			body, hdr := getBytes(t, url)
			if chain.Header(body) != h || hdr.Get("X-Block-Height") != "3" {
				t.Fatalf("%s: %d bytes, height %q", url, len(body), hdr.Get("X-Block-Height"))
			}
		}
		if body, hdr := getBytes(t, base+"/tip.bin"); chain.Header(body) != hs[4] || hdr.Get("X-Block-Height") != "5" {
			t.Fatal("tip.bin")
		}
		for _, route := range []string{"/headers", "/headers.bin"} {
			body, _ := getBytes(t, base+route+"?height=4&count=10")
			if len(body) != 2*chain.Size || chain.Header(body[:chain.Size]) != hs[3] || chain.Header(body[chain.Size:]) != hs[4] {
				t.Fatalf("%s: %d bytes", route, len(body))
			}
			if body, _ := getBytes(t, base+route+"?height=50&count=10"); len(body) != 0 {
				t.Fatalf("%s past the tip: %d bytes", route, len(body))
			}
		}
	}
}

func TestLegacy(t *testing.T) {
	p := testchain.Params(t)
	tr := testchain.Open(t, p)
	hs := testchain.Grow(t, tr, p.Genesis, 0, 4, 1)
	srv := serve(t, tr, "")
	ok := func(path string) any {
		v := getJSON(t, srv.URL+path, 200)
		if v["status"] != "success" {
			t.Fatalf("%s: %v", path, v)
		}
		return v["value"]
	}
	if ok("/getChain") != "lab" || ok("/getPresentHeight") != float64(4) || ok("/findChainTipHashHex") != hs[3].Hash().String() {
		t.Fatal("chain, height or tip hash")
	}
	if v := ok("/getInfo").(map[string]any); v["chain"] != "lab" || v["heightBulk"] != float64(4) || v["heightLive"] != float64(4) || v["storage"] != "bheaderd" || fmt.Sprint(v["liveIngestors"]) != "[test]" || fmt.Sprint(v["bulkIngestors"]) != "[]" || fmt.Sprint(v["packages"]) != "[]" {
		t.Fatalf("info %v", v)
	}
	if v := ok("/findChainTipHeaderHex").(map[string]any); v["hash"] != hs[3].Hash().String() || v["height"] != float64(4) {
		t.Fatalf("tip header %v", v)
	}
	if v := ok("/findHeaderHexForHeight?height=2").(map[string]any); v["merkleRoot"] != hs[1].Root().String() {
		t.Fatalf("by height %v", v)
	}
	if v := ok("/findHeaderHexForBlockHash?hash=" + hs[0].Hash().String()).(map[string]any); v["height"] != float64(1) {
		t.Fatalf("by hash %v", v)
	}
	if v := ok("/getHeaders?height=3&count=5"); v != hex.EncodeToString(append(append([]byte{}, hs[2][:]...), hs[3][:]...)) {
		t.Fatalf("headers %v", v)
	}
	if v := getJSON(t, srv.URL+"/findHeaderHexForHeight?height=40", 404); v["status"] != "error" || v["code"] != "ERR_NOT_FOUND" {
		t.Fatalf("%v", v)
	}
	if v := getJSON(t, srv.URL+"/findHeaderHexForHeight", 400); v["code"] != "ERR_INVALID_PARAMS" {
		t.Fatalf("%v", v)
	}
}

// TestNotReady: below its checkpoint a tracker answers 503, never 404 and
// never a header: "cannot say yet" must not read as "no such header".
func TestNotReady(t *testing.T) {
	p := testchain.Params(t)
	full := testchain.Open(t, p)
	hs := testchain.Grow(t, full, p.Genesis, 0, 4, 1)
	p2 := *p
	p2.Checkpoints = []chain.Checkpoint{{Height: 3, Hash: hs[2].Hash()}}
	tr := testchain.Open(t, &p2)
	if _, err := tr.Offer(hs[0], "test"); err != nil {
		t.Fatal(err)
	}
	srv := serve(t, tr, "")
	for _, path := range []string{
		"/v1/tip", "/v1/root/1", "/v1/root/9", "/v1/header/" + hs[0].Hash().String(), "/chaintracks/v2/height", "/chaintracks/v2/tip",
		"/chaintracks/v2/header/height/1", "/chaintracks/v2/headers?height=0&count=2", "/getPresentHeight", "/findHeaderHexForHeight?height=1", "/readyz",
	} {
		resp, err := http.Get(srv.URL + path) //nolint:noctx,gosec // a test server
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusServiceUnavailable || resp.Header.Get("Retry-After") == "" {
			t.Fatalf("%s: status %d below the checkpoint", path, resp.StatusCode)
		}
	}
	if v := getJSON(t, srv.URL+"/healthz", 200); v["ready"] != false {
		t.Fatalf("health %v", v)
	}
	for _, h := range hs[1:] {
		if _, err := tr.Offer(h, "test"); err != nil {
			t.Fatal(err)
		}
	}
	getJSON(t, srv.URL+"/v1/root/1", 200)
	getJSON(t, srv.URL+"/v1/root/9", 404)
}

func TestCORS(t *testing.T) {
	p := testchain.Params(t)
	tr := testchain.Open(t, p)
	_, hdr := getBytes(t, serve(t, tr, "").URL+"/v1/tip")
	if hdr.Get("Access-Control-Allow-Origin") != "" {
		t.Fatal("CORS is sent though it was not asked for")
	}
	srv := serve(t, tr, "*")
	if _, hdr := getBytes(t, srv.URL+"/v1/tip"); hdr.Get("Access-Control-Allow-Origin") != "*" {
		t.Fatal("no CORS header")
	}
	req, _ := http.NewRequestWithContext(context.Background(), http.MethodOptions, srv.URL+"/getPresentHeight", nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent || resp.Header.Get("Access-Control-Allow-Methods") == "" {
		t.Fatalf("preflight: %d", resp.StatusCode)
	}
}

// events reads n server-sent events from url.
func events(ctx context.Context, t *testing.T, url string, out chan<- map[string]any) {
	t.Helper()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return
	}
	defer func() { _ = resp.Body.Close() }()
	sc := bufio.NewScanner(resp.Body)
	for sc.Scan() {
		if data, ok := strings.CutPrefix(sc.Text(), "data: "); ok {
			var v map[string]any
			if json.Unmarshal([]byte(data), &v) == nil {
				out <- v
			}
		}
	}
}

func next(t *testing.T, ch <-chan map[string]any) map[string]any {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(5 * time.Second):
		t.Fatal("no event")
		return nil
	}
}

func TestStreams(t *testing.T) {
	p := testchain.Params(t)
	tr := testchain.Open(t, p)
	hs := testchain.Grow(t, tr, p.Genesis, 0, 3, 1)
	srv := serve(t, tr, "")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	tips, native, reorgs := make(chan map[string]any, 8), make(chan map[string]any, 8), make(chan map[string]any, 8)
	go events(ctx, t, srv.URL+"/chaintracks/v2/tip/stream", tips)
	go events(ctx, t, srv.URL+"/v1/tip/stream", native)
	go events(ctx, t, srv.URL+"/chaintracks/v2/reorg/stream", reorgs)

	// Each tip stream starts with the tip.
	if v := next(t, tips); v["hash"] != hs[2].Hash().String() || v["height"] != float64(3) || v["merkleRoot"] != hs[2].Root().String() {
		t.Fatalf("first tip %v", v)
	}
	if v := next(t, native); v["hash"] != hs[2].Hash().String() || v["known"] != true {
		t.Fatalf("first native tip %v", v)
	}
	time.Sleep(100 * time.Millisecond) // the reorg stream is listening
	h4 := testchain.Grow(t, tr, hs[2], 3, 1, 1)[0]
	if v := next(t, tips); v["hash"] != h4.Hash().String() {
		t.Fatalf("new tip %v", v)
	}
	if v := next(t, native); v["height"] != float64(4) || v["removed"] != nil {
		t.Fatalf("new native tip %v", v)
	}

	// A branch from height 2 that wins: the reorg stream names what left.
	b := testchain.Mine(t, hs[1].Hash(), testchain.T0+3*600, testchain.Easy, 2)
	for i := 0; i < 3; i++ {
		if _, err := tr.Offer(b, "other"); err != nil {
			t.Fatal(err)
		}
		if i < 2 {
			b = testchain.Mine(t, b.Hash(), testchain.T0+uint32(4+i)*600, testchain.Easy, 2)
		}
	}
	v := next(t, reorgs)
	orphaned := v["orphanedHashes"].([]any)
	if v["depth"] != float64(2) || len(orphaned) != 2 || orphaned[0] != hs[2].Hash().String() || orphaned[1] != h4.Hash().String() ||
		v["commonAncestor"].(map[string]any)["height"] != float64(2) || v["newTip"].(map[string]any)["hash"] != b.Hash().String() {
		t.Fatalf("reorg %v", v)
	}
	if v := next(t, native); v["ancestor"] != float64(2) || len(v["removed"].([]any)) != 2 {
		t.Fatalf("native reorg %v", v)
	}
	select {
	case v := <-reorgs:
		t.Fatalf("a second reorg event %v", v)
	default:
	}
}

// TestStreamLimit: one more event stream than is served is answered 503.
func TestStreamLimit(t *testing.T) {
	p := testchain.Params(t)
	tr := testchain.Open(t, p)
	srv := httptest.NewServer((&Server{Tracker: tr, MaxStreams: 1}).Handler())
	defer srv.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	first := make(chan map[string]any, 1)
	go events(ctx, t, srv.URL+"/v1/tip/stream", first)
	next(t, first) // the first stream is open: it sent the tip
	getJSON(t, srv.URL+"/v1/tip/stream", http.StatusServiceUnavailable)
	getJSON(t, srv.URL+"/v1/tip", http.StatusOK)
}
