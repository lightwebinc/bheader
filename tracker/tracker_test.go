package tracker

import (
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/lightwebinc/headerd/chain"
)

const easy = 0x207fffff

// mine makes a header on prev that meets bits.
func mine(t testing.TB, prev chain.Hash, at uint32, bits uint32, salt byte) chain.Header {
	t.Helper()
	var h chain.Header
	binary.LittleEndian.PutUint32(h[0:4], 1)
	copy(h[4:36], prev[:])
	h[36] = salt // a root of its own, so two headers on one parent differ
	binary.LittleEndian.PutUint32(h[37:41], at)
	binary.LittleEndian.PutUint32(h[68:72], at)
	binary.LittleEndian.PutUint32(h[72:76], bits)
	target, err := chain.Target(bits)
	if err != nil {
		t.Fatal(err)
	}
	for n := uint32(0); ; n++ {
		binary.LittleEndian.PutUint32(h[76:80], n)
		if chain.Meets(h.Hash(), target) {
			return h
		}
	}
}

const t0 = 1_700_000_000

func private(t testing.TB) *chain.Params {
	t.Helper()
	return &chain.Params{Name: "lab", Genesis: mine(t, chain.Hash{}, t0, easy, 0), PowLimit: easy}
}

func open(t testing.TB, p *chain.Params, dir string) *Tracker {
	t.Helper()
	tr, err := New(Options{Params: p, Dir: dir, Now: func() time.Time { return time.Unix(t0+1_000_000, 0) }})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tr.Close() })
	return tr
}

// grow extends from a header n times and returns the headers made.
func grow(t testing.TB, tr *Tracker, from chain.Header, height uint32, n int, salt byte) []chain.Header {
	t.Helper()
	var out []chain.Header
	prev := from
	for i := 0; i < n; i++ {
		height++
		h := mine(t, prev.Hash(), t0+height*600, easy, salt)
		if _, err := tr.Offer(h, "test"); err != nil {
			t.Fatalf("height %d: %v", height, err)
		}
		out = append(out, h)
		prev = h
	}
	return out
}

func TestExtendAndAnswer(t *testing.T) {
	p := private(t)
	tr := open(t, p, "")
	hs := grow(t, tr, p.Genesis, 0, 10, 1)
	tip := tr.Tip()
	if tip.Height != 10 || tip.Hash != hs[9].Hash() {
		t.Fatalf("tip %d %s", tip.Height, tip.Hash)
	}
	if out, err := tr.Offer(hs[3], "test"); err != nil || out != Known {
		t.Fatalf("a header held: %v %v", out, err)
	}
	if ok, err := tr.Verify(hs[4].Root(), 5); err != nil || !ok {
		t.Fatalf("its own root: %v %v", ok, err)
	}
	if ok, err := tr.Verify(hs[4].Root(), 6); err != nil || ok {
		t.Fatalf("another height's root: %v %v", ok, err)
	}
	if ok, err := tr.Verify(hs[4].Root(), 99); err != nil || ok {
		t.Fatalf("a height not held: %v %v", ok, err)
	}
	if in, ok := tr.ByHash(hs[6].Hash()); !ok || in.Height != 7 {
		t.Fatalf("by hash: %v %d", ok, in.Height)
	}
	if got := tr.Headers(9, 5); len(got) != 2*chain.Size || chain.Header(got[chain.Size:]) != hs[9] {
		t.Fatalf("headers: %d bytes", len(got))
	}
	s := tr.Stats().Sources["test"]
	if s.Offered != 11 || s.Extended != 10 || s.Known != 1 {
		t.Fatalf("source %+v", s)
	}
}

func TestRefusals(t *testing.T) {
	p := private(t)
	p.MinBits = easy
	tr := open(t, p, "")
	hs := grow(t, tr, p.Genesis, 0, 3, 1)
	tip := hs[2].Hash()

	orphan := mine(t, chain.Hash{9}, t0+2400, easy, 1)
	bad := mine(t, tip, t0+2400, easy, 1)
	for n := uint32(0); ; n++ { // a nonce that misses the target
		binary.LittleEndian.PutUint32(bad[76:80], n)
		target, _ := chain.Target(easy)
		if !chain.Meets(bad.Hash(), target) {
			break
		}
	}
	future := mine(t, tip, t0+1_000_000+3*3600, easy, 1)
	var nobits chain.Header
	copy(nobits[:], bad[:])
	binary.LittleEndian.PutUint32(nobits[72:76], 0x2100ffff) // above the network's limit
	for _, c := range []struct {
		h    chain.Header
		want error
	}{{orphan, ErrOrphan}, {bad, ErrWork}, {future, ErrFuture}, {nobits, ErrWork}} {
		if _, err := tr.Offer(c.h, "liar"); !errors.Is(err, c.want) {
			t.Fatalf("got %v, want %v", err, c.want)
		}
	}
	if tr.Tip().Height != 3 {
		t.Fatal("a refused header was stored")
	}
	s := tr.Stats().Sources["liar"]
	if s.Refused["orphan"] != 1 || s.Refused["work"] != 2 || s.Refused["future"] != 1 {
		t.Fatalf("refusals %v", s.Refused)
	}

	// A floor refuses a target easier than it, whatever work the header has.
	hard := private(t)
	hard.PowLimit, hard.MinBits = easy, 0x1f7fffff
	tr2 := open(t, hard, "")
	if _, err := tr2.Offer(mine(t, hard.Genesis.Hash(), t0+600, easy, 1), "liar"); !errors.Is(err, ErrFloor) {
		t.Fatalf("got %v, want the floor", err)
	}
}

func TestBranchAndReorg(t *testing.T) {
	p := private(t)
	dir := t.TempDir()
	tr := open(t, p, dir)
	events, stop := tr.Subscribe()
	defer stop()
	a := grow(t, tr, p.Genesis, 0, 5, 1) // heights 1..5

	// A branch from height 2: one header is a branch, two tie, three win.
	b1 := mine(t, a[1].Hash(), t0+3*600, easy, 2)
	b2 := mine(t, b1.Hash(), t0+4*600, easy, 2)
	b3 := mine(t, b2.Hash(), t0+5*600, easy, 2)
	b4 := mine(t, b3.Hash(), t0+6*600, easy, 2)
	for _, h := range []chain.Header{b1, b2, b3} {
		if out, err := tr.Offer(h, "other"); err != nil || out != Branched {
			t.Fatalf("branch: %v %v", out, err)
		}
	}
	if tr.Tip().Hash != a[4].Hash() {
		t.Fatal("a branch with equal work replaced the chain seen first")
	}
	if _, ok := tr.ByHash(b2.Hash()); ok {
		t.Fatal("a branch header is answered as the chain's")
	}
	if ok, _ := tr.Verify(b2.Root(), 4); ok {
		t.Fatal("a branch header's root verifies")
	}
	for len(events) > 0 {
		<-events
	}
	if out, err := tr.Offer(b4, "other"); err != nil || out != Extended {
		t.Fatalf("the winning header: %v %v", out, err)
	}
	ev := <-events
	if ev.Reorg == nil || ev.Reorg.Ancestor.Height != 2 || len(ev.Reorg.Orphaned) != 3 ||
		ev.Reorg.Orphaned[0] != a[2].Hash() || ev.Reorg.Orphaned[2] != a[4].Hash() || ev.Tip.Hash != b4.Hash() || ev.Tip.Height != 6 {
		t.Fatalf("event %+v", ev)
	}
	if ok, _ := tr.Verify(a[3].Root(), 4); ok {
		t.Fatal("a replaced header's root still verifies")
	}
	if ok, _ := tr.Verify(b2.Root(), 4); !ok {
		t.Fatal("the new chain's root does not verify")
	}
	if _, ok := tr.ByHash(a[4].Hash()); ok {
		t.Fatal("a replaced header is still answered")
	}

	// The old chain can win back, from the headers kept on the branch.
	a6 := mine(t, a[4].Hash(), t0+6*600, easy, 1)
	a7 := mine(t, a6.Hash(), t0+7*600, easy, 1)
	if out, err := tr.Offer(a6, "test"); err != nil || out != Branched {
		t.Fatalf("%v %v", out, err)
	}
	if out, err := tr.Offer(a7, "test"); err != nil || out != Extended {
		t.Fatalf("%v %v", out, err)
	}
	if tip := tr.Tip(); tip.Height != 7 || tip.Hash != a7.Hash() {
		t.Fatalf("tip %d", tip.Height)
	}
	if tr.Stats().Reorgs != 2 {
		t.Fatalf("reorgs %d", tr.Stats().Reorgs)
	}

	// What is on disk is the best chain, and loads to the same tip.
	if err := tr.Close(); err != nil {
		t.Fatal(err)
	}
	again := open(t, p, dir)
	if tip := again.Tip(); tip.Height != 7 || tip.Hash != a7.Hash() {
		t.Fatalf("after a restart: tip %d", tip.Height)
	}
	if ok, _ := again.Verify(a[3].Root(), 4); !ok {
		t.Fatal("after a restart: the chain's root does not verify")
	}
}

func TestDiskIsNotTrusted(t *testing.T) {
	p := private(t)
	dir := t.TempDir()
	tr := open(t, p, dir)
	grow(t, tr, p.Genesis, 0, 8, 1)
	if err := tr.Close(); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(dir, "lab.headers")
	data, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	data[5*chain.Size+4] ^= 1 // height 5 no longer follows height 4
	if err := os.WriteFile(file, append(data, 1, 2, 3), 0o600); err != nil {
		t.Fatal(err)
	}
	again := open(t, p, dir)
	if tip := again.Tip(); tip.Height != 4 {
		t.Fatalf("tip %d, want 4: a header that fails its check and what follows are dropped", tip.Height)
	}
	if st, _ := os.Stat(file); st.Size() != 5*chain.Size {
		t.Fatalf("file is %d bytes", st.Size())
	}

	// Another network's file is not this network's chain.
	other := private(t)
	other.Genesis = mine(t, chain.Hash{}, t0+1, easy, 7)
	if err := again.Close(); err != nil {
		t.Fatal(err)
	}
	fresh := open(t, other, dir)
	if fresh.Tip().Height != 0 || fresh.Tip().Hash != other.Genesis.Hash() {
		t.Fatal("another network's headers were kept")
	}

	// One directory, one process.
	if _, err := New(Options{Params: other, Dir: dir}); !errors.Is(err, ErrLocked) {
		t.Fatalf("a second tracker on the directory: %v", err)
	}
}

func TestCheckpoint(t *testing.T) {
	p := private(t)
	tr := open(t, p, "")
	a := grow(t, tr, p.Genesis, 0, 6, 1)
	_ = tr.Close()

	p2 := *p
	p2.Checkpoint = &chain.Checkpoint{Height: 4, Hash: a[3].Hash()}
	p2.MinWork = nil
	tr2 := open(t, &p2, "")
	for i, h := range a[:3] {
		if _, err := tr2.Offer(h, "test"); err != nil {
			t.Fatal(err)
		}
		if tr2.Ready() {
			t.Fatalf("ready at height %d, below the checkpoint", i+1)
		}
		if _, err := tr2.Verify(h.Root(), uint32(i+1)); !errors.Is(err, ErrNotReady) {
			t.Fatalf("answered below the checkpoint: %v", err)
		}
	}
	// Another header at the checkpoint's height, and a branch below it.
	if _, err := tr2.Offer(mine(t, a[2].Hash(), t0+4*600, easy, 9), "liar"); !errors.Is(err, ErrCheckpoint) {
		t.Fatalf("got %v", err)
	}
	if _, err := tr2.Offer(mine(t, a[0].Hash(), t0+2*600, easy, 9), "liar"); !errors.Is(err, ErrCheckpoint) {
		t.Fatalf("got %v", err)
	}
	for _, h := range a[3:] {
		if _, err := tr2.Offer(h, "test"); err != nil {
			t.Fatal(err)
		}
	}
	if !tr2.Ready() {
		t.Fatal("not ready past the checkpoint")
	}
	if _, err := tr2.Offer(mine(t, a[1].Hash(), t0+3*600, easy, 9), "liar"); !errors.Is(err, ErrCheckpoint) {
		t.Fatalf("a branch from below the checkpoint: %v", err)
	}
	if out, err := tr2.Offer(mine(t, a[4].Hash(), t0+6*600, easy, 9), "other"); err != nil || out != Branched {
		t.Fatalf("a branch above the checkpoint: %v %v", out, err)
	}
}

// TestRule: with the difficulty rule on, a header whose bits are not the
// rule's is refused though it carries the work it claims, on the chain and
// on a branch.
func TestRule(t *testing.T) {
	p := private(t)
	p.Retarget = true
	tr := open(t, p, "")
	a := grow(t, tr, p.Genesis, 0, chain.DAAContext+10, 1) // spaced 600 s: the rule gives the limit
	height := uint32(len(a))
	tip := a[len(a)-1]
	harder := mine(t, tip.Hash(), t0+(height+1)*600, 0x207ffffe, 1)
	if _, err := tr.Offer(harder, "liar"); !errors.Is(err, ErrRule) {
		t.Fatalf("got %v, want the rule", err)
	}
	side := mine(t, a[len(a)-3].Hash(), t0+(height-1)*600, 0x207ffffe, 3)
	if _, err := tr.Offer(side, "liar"); !errors.Is(err, ErrRule) {
		t.Fatalf("on a branch: got %v, want the rule", err)
	}
	if out, err := tr.Offer(mine(t, a[len(a)-3].Hash(), t0+(height-1)*600, easy, 3), "other"); err != nil || out != Branched {
		t.Fatalf("a branch the rule allows: %v %v", out, err)
	}
}

// TestWindow: a long chain keeps a bounded tail in memory and still
// answers every height; a branch from behind the window is refused.
func TestWindow(t *testing.T) {
	p := private(t)
	tr, err := New(Options{Params: p, Window: 8, Now: func() time.Time { return time.Unix(t0+10_000_000, 0) }})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tr.Close() }()
	a := grow(t, tr, p.Genesis, 0, 1000, 1)
	if len(tr.recent) > 2*(8+chain.DAAContext+1) {
		t.Fatalf("%d headers kept in memory", len(tr.recent))
	}
	for _, i := range []int{0, 1, 500, 998, 999} {
		in, ok := tr.ByHash(a[i].Hash())
		if !ok || in.Height != uint32(i+1) || in.Header != a[i] {
			t.Fatalf("height %d: %v", i+1, ok)
		}
		if ok, err := tr.Verify(a[i].Root(), uint32(i+1)); err != nil || !ok {
			t.Fatalf("height %d does not verify", i+1)
		}
	}
	if _, err := tr.Offer(mine(t, a[100].Hash(), t0+102*600, easy, 5), "liar"); !errors.Is(err, ErrDeep) {
		t.Fatalf("a branch from far back: %v", err)
	}
}

// TestBulk runs a network's real headers through a tracker on disk and
// loads them again. It runs only when HEADERD_BULK names a directory of the
// public bulk files (see chain's TestBulk).
func TestBulk(t *testing.T) {
	dir := os.Getenv("HEADERD_BULK")
	if dir == "" {
		t.Skip("HEADERD_BULK is not set")
	}
	p, prefix := chain.Mainnet(), "mainNet"
	if os.Getenv("HEADERD_BULK_NET") == "test" {
		p, prefix = chain.Testnet(), "testNet"
	}
	home := t.TempDir()
	tr, err := New(Options{Params: p, Dir: home})
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	for n := 0; ; n++ {
		data, err := os.ReadFile(filepath.Join(dir, fmt.Sprintf("%s_%d.headers", prefix, n)))
		if err != nil {
			break
		}
		if n == 0 {
			data = data[chain.Size:] // genesis is the profile's
		}
		if _, err := tr.OfferAll(data, "bulk"); err != nil {
			t.Fatalf("file %d: %v", n, err)
		}
	}
	tip := tr.Tip()
	t.Logf("%s: tip %d %s, work %x, ready %v, stored in %s", p.Name, tip.Height, tip.Hash, tr.Work(), tr.Ready(), time.Since(start))
	if !tr.Ready() {
		t.Fatal("not ready past the checkpoint")
	}
	if err := tr.Close(); err != nil {
		t.Fatal(err)
	}
	start = time.Now()
	again, err := New(Options{Params: p, Dir: home})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = again.Close() }()
	if again.Tip() != tip {
		t.Fatalf("after a restart: tip %d", again.Tip().Height)
	}
	t.Logf("loaded and checked again in %s", time.Since(start))
	in, ok := again.ByHash(p.Checkpoint.Hash)
	if !ok || in.Height != p.Checkpoint.Height {
		t.Fatal("the checkpoint is not found by its hash")
	}
}
