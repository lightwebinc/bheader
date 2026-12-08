package chain

import "math/big"

// The difficulty rule in force on BSV since height 504,032: the target of a
// header is set from the work done and the time taken over a window of 144
// blocks that ends at its parent. Each end of the window is the median, by
// time, of three consecutive headers, so one header with a wrong clock
// cannot move it.
const (
	spacing   = 600 // seconds a block is meant to take
	daaWindow = 144 // blocks in the window
	// DAAContext is how many headers before a header its target depends
	// on: the window, and two more at each end for the medians.
	DAAContext = daaWindow + 3
)

// Ancestor is what the rule reads of a header before the one being checked.
type Ancestor struct {
	Time uint32
	Bits uint32
	// Work is the cumulative work of the chain up to and including this
	// header. Only differences are used, so any common base will do.
	Work *big.Int
}

// suitable is the median, by time, of the headers at h-2, h-1 and h, by the
// same three comparisons the consensus code makes (which matter when times
// are equal).
func suitable(at func(uint32) Ancestor, h uint32) Ancestor {
	b := [3]Ancestor{at(h - 2), at(h - 1), at(h)}
	if b[0].Time > b[2].Time {
		b[0], b[2] = b[2], b[0]
	}
	if b[0].Time > b[1].Time {
		b[0], b[1] = b[1], b[0]
	}
	if b[1].Time > b[2].Time {
		b[1], b[2] = b[2], b[1]
	}
	return b[1]
}

// NextBits is the compact target the rule gives the header at height, whose
// time is t, on the chain at answers for: at(h) is the header at height h
// below it, and is asked only for heights from height-DAAContext to
// height-1. The caller makes sure height is above p.DAAHeight and at least
// DAAContext.
func (p *Params) NextBits(at func(uint32) Ancestor, height uint32, t uint32) uint32 {
	prev := height - 1
	if p.MinDifficultyGap != 0 && uint64(t) > uint64(at(prev).Time)+uint64(p.MinDifficultyGap) {
		return p.PowLimit
	}
	last := suitable(at, prev)
	first := suitable(at, prev-daaWindow)

	work := new(big.Int).Sub(last.Work, first.Work)
	work.Mul(work, big.NewInt(spacing))
	span := int64(last.Time) - int64(first.Time)
	if span > 2*daaWindow*spacing {
		span = 2 * daaWindow * spacing
	} else if span < daaWindow/2*spacing {
		span = daaWindow / 2 * spacing
	}
	work.Div(work, big.NewInt(span))
	limit, _ := Target(p.PowLimit)
	if work.Sign() <= 0 {
		return p.PowLimit
	}
	// 2^256 / work - 1, written so that it fits in 256 bits.
	target := new(big.Int).Sub(two256, work)
	target.Div(target, work)
	if target.Cmp(limit) > 0 {
		return p.PowLimit
	}
	return Compact(target)
}

// MedianSpan is how many headers before a header its time is held to.
const MedianSpan = 11

// MedianTime is the median of the times of the headers before height, up to
// MedianSpan of them, on the chain at answers for. A header's time must be
// later than it. The caller makes sure height is above 0.
func MedianTime(at func(uint32) Ancestor, height uint32) uint32 {
	var times [MedianSpan]uint32
	n := 0
	for h := height; h > 0 && n < MedianSpan; h-- {
		v := at(h - 1).Time
		i := n
		for ; i > 0 && times[i-1] > v; i-- {
			times[i] = times[i-1]
		}
		times[i] = v
		n++
	}
	return times[n/2]
}
