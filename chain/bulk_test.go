package chain

import (
	"fmt"
	"math/big"
	"os"
	"path/filepath"
	"testing"
)

// TestBulk holds a network's real headers to this package: every header's
// work, its link to the one before, and above DAAHeight the difficulty
// rule. It needs the headers on disk, so it runs only when HEADERD_BULK
// names a directory of <prefix>_<n>.headers files (100,000 headers each,
// the public bulk format); HEADERD_BULK_NET is "main" (default) or "test".
func TestBulk(t *testing.T) {
	dir := os.Getenv("HEADERD_BULK")
	if dir == "" {
		t.Skip("HEADERD_BULK is not set")
	}
	p, prefix := Mainnet(), "mainNet"
	if os.Getenv("HEADERD_BULK_NET") == "test" {
		p, prefix = Testnet(), "testNet"
	}
	var anc []Ancestor
	var prev Hash
	work := new(big.Int)
	height := uint32(0)
	ruled, eased := 0, 0
	for n := 0; ; n++ {
		data, err := os.ReadFile(filepath.Join(dir, fmt.Sprintf("%s_%d.headers", prefix, n)))
		if err != nil {
			if n == 0 {
				t.Fatal(err)
			}
			break
		}
		for off := 0; off+Size <= len(data); off += Size {
			h := Header(data[off : off+Size])
			hash := h.Hash()
			if height == 0 {
				if h != p.Genesis {
					t.Fatalf("genesis is %x", h[:])
				}
			} else if h.Prev() != prev {
				t.Fatalf("height %d does not follow %s", height, prev)
			}
			target, err := Target(h.Bits())
			if err != nil || !Meets(hash, target) {
				t.Fatalf("height %d: work (%v)", height, err)
			}
			if p.Retarget && height > p.DAAHeight {
				at := func(i uint32) Ancestor { return anc[i] }
				want := p.NextBits(at, height, h.Time())
				if want != h.Bits() {
					t.Fatalf("height %d: bits %08x, the rule gives %08x", height, h.Bits(), want)
				}
				ruled++
				if h.Bits() == p.PowLimit {
					eased++
				}
			}
			work = new(big.Int).Add(work, Work(target))
			if c := p.Checkpoint; c != nil && c.Height == height {
				if c.Hash != hash {
					t.Fatalf("checkpoint %d is %s", height, hash)
				}
				if p.MinWork != nil && work.Cmp(p.MinWork) != 0 {
					t.Fatalf("work at the checkpoint is %x, the profile says %x", work, p.MinWork)
				}
			}
			anc = append(anc, Ancestor{Time: h.Time(), Bits: h.Bits(), Work: work})
			prev = hash
			height++
		}
	}
	t.Logf("%s: %d headers, tip %s, work %064x, %d held to the rule (%d at the limit)", p.Name, height, prev, work, ruled, eased)
	if c := p.Checkpoint; c != nil && height > c.Height && p.MinWork != nil && work.Cmp(p.MinWork) < 0 {
		t.Fatalf("work %x is below the profile's minimum", work)
	}
}
