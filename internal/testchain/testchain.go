// Package testchain makes small chains at the regression-test difficulty,
// for tests.
package testchain

import (
	"encoding/binary"
	"testing"
	"time"

	"github.com/lightwebinc/bheader/chain"
	"github.com/lightwebinc/bheader/tracker"
)

// Easy is the regression-test limit: about every second hash meets it.
const Easy = 0x207fffff

// T0 is the time of every test chain's genesis.
const T0 = 1_700_000_000

// Mine makes a header on prev at time at that meets bits. salt gives it a
// root of its own.
func Mine(t testing.TB, prev chain.Hash, at uint32, bits uint32, salt byte) chain.Header {
	t.Helper()
	var h chain.Header
	binary.LittleEndian.PutUint32(h[0:4], 1)
	copy(h[4:36], prev[:])
	h[36] = salt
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

// Params is a private chain with a genesis of its own.
func Params(t testing.TB) *chain.Params {
	t.Helper()
	return &chain.Params{Name: "lab", Genesis: Mine(t, chain.Hash{}, T0, Easy, 0), PowLimit: Easy}
}

// Open makes a tracker in memory whose clock is well after the chain's.
func Open(t testing.TB, p *chain.Params) *tracker.Tracker {
	t.Helper()
	tr, err := tracker.New(tracker.Options{Params: p, Now: func() time.Time { return time.Unix(T0+10_000_000, 0) }})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tr.Close() })
	return tr
}

// Grow extends tr from a header at height by n headers and returns them.
func Grow(t testing.TB, tr *tracker.Tracker, from chain.Header, height uint32, n int, salt byte) []chain.Header {
	t.Helper()
	var out []chain.Header
	prev := from
	for i := 0; i < n; i++ {
		height++
		h := Mine(t, prev.Hash(), T0+height*600, Easy, salt)
		if _, err := tr.Offer(h, "test"); err != nil {
			t.Fatalf("height %d: %v", height, err)
		}
		out = append(out, h)
		prev = h
	}
	return out
}
