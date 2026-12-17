// Package tracker keeps one network's block headers: it takes headers from
// whoever offers them, checks each one itself, keeps the chain with the
// most work, and answers what the root is at a height and what the tip is.
//
// A source only proposes. Nothing is stored that does not pass every check
// (Offer), so a source that lies can delay the tracker and can never make
// it hold a header without the work. What the tracker trusts is in its
// profile (chain.Params): the genesis header, the checkpoints and the
// minimum work a release was built with.
package tracker

import (
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"math/big"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lightwebinc/bheader/chain"
)

// Refusals. A header refused is not stored, and the same header may be
// offered again.
var (
	// ErrOrphan is a header whose parent the tracker does not hold.
	ErrOrphan = errors.New("tracker: the header's parent is not held")
	// ErrWork is a header whose hash is above its target, or whose target
	// is not one the network allows.
	ErrWork = errors.New("tracker: the header does not carry the work it claims")
	// ErrRule is a header whose target is not the one the difficulty rule
	// gives at its place in the chain.
	ErrRule = errors.New("tracker: the header's target is not the one the difficulty rule gives")
	// ErrFloor is a header easier than the profile's floor.
	ErrFloor = errors.New("tracker: the header's target is easier than the profile's floor")
	// ErrCheckpoint is a header that contradicts one of the profile's
	// checkpoints: another header at its height, or a branch from below
	// one the chain has passed.
	ErrCheckpoint = errors.New("tracker: the header contradicts a checkpoint")
	// ErrTime is a header whose time is not after the median of the eleven
	// before it.
	ErrTime = errors.New("tracker: the header's time is not after the median of the eleven before it")
	// ErrFuture is a header timed more than two hours ahead of this clock.
	ErrFuture = errors.New("tracker: the header's time is more than two hours ahead")
	// ErrDeep is a branch that leaves the chain further back than the
	// tracker keeps what it needs to check it.
	ErrDeep = errors.New("tracker: the branch leaves the chain too far back to check")
	// ErrFull is a branch header offered while as many are kept as the
	// tracker keeps.
	ErrFull = errors.New("tracker: as many branch headers are kept as the tracker keeps")
	// ErrStorage is a tracker whose storage failed. It takes and answers
	// nothing more: the process is to be started again, which reads and
	// checks what is on disk.
	ErrStorage = errors.New("tracker: storage failed")
	// ErrForeign is a directory whose headers begin at another network's
	// genesis.
	ErrForeign = errors.New("tracker: the headers kept belong to another network")
)

var reasons = []struct {
	err error
	s   string
}{
	{ErrOrphan, "orphan"}, {ErrWork, "work"}, {ErrRule, "rule"}, {ErrFloor, "floor"},
	{ErrCheckpoint, "checkpoint"}, {ErrTime, "time"}, {ErrFuture, "future"}, {ErrDeep, "deep"},
	{ErrFull, "full"}, {ErrStorage, "storage"},
}

// Reasons are the labels a refusal is counted by.
func Reasons() []string {
	out := make([]string, 0, len(reasons)+1)
	for _, r := range reasons {
		out = append(out, r.s)
	}
	return append(out, "other")
}

// Reason is the label of a refusal.
func Reason(err error) string {
	for _, r := range reasons {
		if errors.Is(err, r.err) {
			return r.s
		}
	}
	return "other"
}

// Outcome is what became of a header that was not refused.
type Outcome int

// Outcomes.
const (
	// Known: the tracker already held it.
	Known Outcome = iota
	// Extended: it is the new tip of the best chain.
	Extended
	// Branched: it is kept on a branch with less work than the best chain.
	Branched
)

// DefaultWindow is how many headers behind the tip a branch may leave the
// chain and still be checked and followed, once the chain has passed its
// last checkpoint. Before that a branch may leave anywhere above the last
// checkpoint passed.
const DefaultWindow = 4096

// MaxBranch is how many headers are kept on branches. It is more than lie
// between two checkpoints of the compiled profiles, so a tracker that was
// fed another chain can always hold the branch that leads to the next one.
const MaxBranch = 1 << 17

// maxFuture is how far ahead of this clock a header's time may be.
const maxFuture = 2 * time.Hour

// Options configure a Tracker.
type Options struct {
	// Params is the network. Required.
	Params *chain.Params
	// Dir is where the headers are kept, in <Dir>/<network>.headers. Empty
	// keeps them in memory only.
	Dir string
	// Window is how far behind the tip a branch may start. Zero is
	// DefaultWindow.
	Window uint32
	// Now is the clock headers' times are held to. Nil is time.Now.
	Now func() time.Time
	// Log receives what an operator should see. Nil discards it.
	Log *slog.Logger
}

// Info is one header of the best chain.
type Info struct {
	Height uint32
	Hash   chain.Hash
	Header chain.Header
}

// Reorg is a change of the best chain that removed headers from it.
type Reorg struct {
	// Orphaned are the hashes no longer on the best chain, lowest first.
	Orphaned []chain.Hash
	// Ancestor is the last header both chains share.
	Ancestor Info
	// Tip is the tip after the change.
	Tip Info
}

// Event is a new tip. Reorg is set when the change removed headers.
type Event struct {
	Tip   Info
	Reorg *Reorg
}

// SourceStats is what one source has offered.
type SourceStats struct {
	Offered  uint64
	Extended uint64
	Branched uint64
	Known    uint64
	Refused  map[string]uint64
	// Claimed is the tip height the source last said it has (Report).
	Claimed uint32
	// Err is the source's last error (Report), empty when it last worked.
	Err string
	// Last is when the source last offered or reported.
	Last time.Time
}

type rec struct {
	h    chain.Header
	hash chain.Hash
	work *big.Int // cumulative, including this header
}

type node struct {
	rec
	height uint32
}

// Tracker is one network's headers. It is safe for concurrent use.
type Tracker struct {
	p      *chain.Params
	window uint32
	now    func() time.Time
	logger *slog.Logger

	mu     sync.RWMutex
	log    log
	count  uint32 // headers on the best chain: the tip's height + 1
	recent []rec  // the best chain from height base to the tip
	base   uint32
	index  map[uint64]uint32     // the first eight bytes of a hash to its height
	clash  map[chain.Hash]uint32 // hashes whose first eight bytes another header has
	side   map[chain.Hash]*node  // headers kept that are not on the best chain
	reorgs uint64
	floor  *big.Int
	limit  *big.Int
	marks  map[uint32]chain.Hash // the profile's checkpoints by height
	passed int                   // how many of them the best chain holds

	failed  atomic.Bool
	failure chan struct{} // closed when storage fails

	subs    map[chan Event]struct{}
	sources map[string]*SourceStats
}

// New opens the tracker, loads the headers it kept and checks every one of
// them again: it does not trust its own disk. What fails is dropped, with
// everything after it.
func New(o Options) (*Tracker, error) {
	if o.Params == nil {
		return nil, errors.New("tracker: no network")
	}
	limit, err := chain.Target(o.Params.PowLimit)
	if err != nil {
		return nil, fmt.Errorf("tracker: the network's limit: %w", err)
	}
	t := &Tracker{
		p: o.Params, window: o.Window, now: o.Now, logger: o.Log, limit: limit,
		index: map[uint64]uint32{}, clash: map[chain.Hash]uint32{}, side: map[chain.Hash]*node{},
		subs: map[chan Event]struct{}{}, sources: map[string]*SourceStats{},
		marks: map[uint32]chain.Hash{}, failure: make(chan struct{}),
	}
	for i, c := range o.Params.Checkpoints {
		if c.Height == 0 || (i > 0 && c.Height <= o.Params.Checkpoints[i-1].Height) {
			return nil, errors.New("tracker: the network's checkpoints are not in order of height")
		}
		t.marks[c.Height] = c.Hash
	}
	if t.window == 0 {
		t.window = DefaultWindow
	}
	if t.now == nil {
		t.now = time.Now
	}
	if t.logger == nil {
		t.logger = slog.New(slog.DiscardHandler)
	}
	if o.Params.MinBits != 0 {
		if t.floor, err = chain.Target(o.Params.MinBits); err != nil {
			return nil, fmt.Errorf("tracker: the network's floor: %w", err)
		}
	}
	if o.Dir == "" {
		t.log = &memLog{}
	} else if t.log, err = openFileLog(o.Dir, o.Params.Name); err != nil {
		return nil, err
	}
	if err := t.load(); err != nil {
		_ = t.log.close()
		return nil, err
	}
	return t, nil
}

func (t *Tracker) load() error {
	data, err := t.log.load()
	if err != nil {
		return err
	}
	g := t.p.Genesis
	target, err := chain.Target(g.Bits())
	if err != nil {
		return fmt.Errorf("tracker: genesis: %w", err)
	}
	if len(data) < chain.Size {
		if err := t.log.write(0, g[:]); err != nil {
			return err
		}
		t.push(rec{h: g, hash: g.Hash(), work: chain.Work(target)})
		return nil
	}
	if chain.Header(data[:chain.Size]) != g {
		// Another network's headers are somebody's: they are not replaced.
		return fmt.Errorf("%w: they do not begin at the genesis of %q; give this network a directory of its own", ErrForeign, t.p.Name)
	}
	t.push(rec{h: g, hash: g.Hash(), work: chain.Work(target)})
	for off := chain.Size; off < len(data); off += chain.Size {
		h := chain.Header(data[off : off+chain.Size])
		hash := h.Hash()
		tip := t.recent[len(t.recent)-1]
		err := error(ErrOrphan)
		var work *big.Int
		if h.Prev() == tip.hash {
			work, err = t.check(&h, hash, t.count, t.bestAt, false)
		}
		if err != nil {
			t.logger.Warn("a header kept on disk fails its check; it and what follows are dropped",
				"height", t.count, "hash", hash.String(), "reason", Reason(err))
			return t.log.write(t.count, nil)
		}
		t.push(rec{h: h, hash: hash, work: new(big.Int).Add(tip.work, work)})
	}
	return nil
}

// Close stops the tracker and releases its directory.
func (t *Tracker) Close() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	for ch := range t.subs {
		close(ch)
	}
	t.subs = map[chan Event]struct{}{}
	return t.log.close()
}

// Params is the network the tracker keeps.
func (t *Tracker) Params() *chain.Params { return t.p }

// push makes r the tip of the best chain, in memory.
func (t *Tracker) push(r rec) {
	t.recent = append(t.recent, r)
	t.addIndex(r.hash, t.count)
	if _, ok := t.marks[t.count]; ok {
		// check held it to the checkpoint's hash. What is kept from below it
		// can never be the chain now.
		t.passed++
		for hash, n := range t.side {
			if n.height <= t.count {
				delete(t.side, hash)
			}
		}
	}
	t.count++
	// Keep what a branch that may still be followed needs to be checked, and
	// no more: the window, or everything above the last checkpoint passed
	// while there are checkpoints ahead.
	if keep := int(t.window) + chain.DAAContext + 1; len(t.recent) > 2*keep {
		drop := len(t.recent) - keep
		if !t.synced() {
			if most := int(t.held()) - chain.DAAContext - 1 - int(t.base); drop > most {
				drop = most
			}
		}
		if drop > 0 {
			t.recent = append([]rec(nil), t.recent[drop:]...)
			t.base += uint32(drop) //nolint:gosec // bounded by the chain's length
		}
	}
}

// synced reports whether the best chain has passed the last checkpoint.
func (t *Tracker) synced() bool { return t.passed == len(t.p.Checkpoints) }

// held is the height of the last checkpoint the best chain has passed: 0,
// the genesis header, before the first.
func (t *Tracker) held() uint32 {
	if t.passed == 0 {
		return 0
	}
	return t.p.Checkpoints[t.passed-1].Height
}

// fail records that storage failed. The tracker takes and answers nothing
// more; Failed tells whoever runs it.
func (t *Tracker) fail(err error) {
	if t.failed.CompareAndSwap(false, true) {
		t.logger.Error("storage failed: nothing more is taken or answered until the process is started again", "err", err)
		close(t.failure)
	}
}

// Failed is closed when the tracker's storage fails. The tracker then
// refuses every header (ErrStorage) and is not Ready: start it again.
func (t *Tracker) Failed() <-chan struct{} { return t.failure }

func key(h chain.Hash) uint64 { return binary.LittleEndian.Uint64(h[:8]) }

// hashAt is the hash of the best chain's header at height, which is held.
func (t *Tracker) hashAt(height uint32) (chain.Hash, bool) {
	if height >= t.base {
		return t.recent[height-t.base].hash, true
	}
	var h chain.Header
	if err := t.log.read(height, h[:]); err != nil {
		t.fail(err)
		return chain.Hash{}, false
	}
	return h.Hash(), true
}

func (t *Tracker) addIndex(hash chain.Hash, height uint32) {
	k := key(hash)
	if at, ok := t.index[k]; ok {
		if other, ok := t.hashAt(at); ok && other != hash {
			t.clash[hash] = height
			return
		}
	}
	t.index[k] = height
}

func (t *Tracker) dropIndex(hash chain.Hash, height uint32) {
	if _, ok := t.clash[hash]; ok {
		delete(t.clash, hash)
		return
	}
	if k := key(hash); t.index[k] == height {
		delete(t.index, k)
	}
}

// find is the height of hash on the best chain.
func (t *Tracker) find(hash chain.Hash) (uint32, bool) {
	if h, ok := t.clash[hash]; ok {
		return h, true
	}
	h, ok := t.index[key(hash)]
	if !ok || h >= t.count {
		return 0, false
	}
	if got, ok := t.hashAt(h); !ok || got != hash {
		return 0, false
	}
	return h, true
}

// bestAt is what the difficulty rule reads of the best chain at height.
func (t *Tracker) bestAt(height uint32) chain.Ancestor {
	r := t.recent[height-t.base]
	return chain.Ancestor{Time: r.h.Time(), Bits: r.h.Bits(), Work: r.work}
}

// check holds h, to be at height on the chain at answers for, to every
// rule, and returns the work it proves.
func (t *Tracker) check(h *chain.Header, hash chain.Hash, height uint32, at func(uint32) chain.Ancestor, live bool) (*big.Int, error) {
	target, err := chain.Target(h.Bits())
	if err != nil || target.Cmp(t.limit) > 0 || !chain.Meets(hash, target) {
		return nil, ErrWork
	}
	if t.floor != nil && target.Cmp(t.floor) > 0 {
		return nil, ErrFloor
	}
	if t.p.Retarget && height > t.p.DAAHeight && height >= chain.DAAContext {
		if want := t.p.NextBits(at, height, h.Time()); want != h.Bits() {
			return nil, fmt.Errorf("%w: %08x, the rule gives %08x", ErrRule, h.Bits(), want)
		}
	}
	if want, ok := t.marks[height]; ok && want != hash {
		return nil, ErrCheckpoint
	}
	if height > 0 && h.Time() <= chain.MedianTime(at, height) {
		return nil, ErrTime
	}
	if live && time.Unix(int64(h.Time()), 0).After(t.now().Add(maxFuture)) {
		return nil, ErrFuture
	}
	return chain.Work(target), nil
}

// Offer hands the tracker one header from the source named src. A header
// that passes every check is stored: as the new tip, or on a branch, which
// becomes the best chain when it carries more work. An error is a refusal
// (Reason labels it); the header is not stored.
func (t *Tracker) Offer(h chain.Header, src string) (Outcome, error) {
	hash := h.Hash()
	t.mu.Lock()
	out, ev, err := t.offer(&h, hash)
	t.note(src, out, err)
	if ev != nil {
		t.notify(*ev)
	}
	t.mu.Unlock()
	return out, err
}

// OfferAll offers a run of headers, 80 bytes each, in order, and stops at
// the first one refused. It returns how many it took, and how many of
// those it did not hold before.
func (t *Tracker) OfferAll(data []byte, src string) (taken, fresh int, err error) {
	if len(data)%chain.Size != 0 {
		return 0, 0, errors.New("tracker: headers are 80 bytes each")
	}
	for off := 0; off < len(data); off += chain.Size {
		out, err := t.Offer(chain.Header(data[off:off+chain.Size]), src)
		if err != nil {
			return taken, fresh, err
		}
		taken++
		if out != Known {
			fresh++
		}
	}
	return taken, fresh, nil
}

func (t *Tracker) offer(h *chain.Header, hash chain.Hash) (Outcome, *Event, error) {
	if t.failed.Load() {
		return 0, nil, ErrStorage
	}
	if _, ok := t.find(hash); ok {
		return Known, nil, nil
	}
	if _, ok := t.side[hash]; ok {
		return Known, nil, nil
	}
	tip := t.recent[len(t.recent)-1]
	prev := h.Prev()
	if prev == tip.hash {
		work, err := t.check(h, hash, t.count, t.bestAt, true)
		if err != nil {
			return 0, nil, err
		}
		if err := t.log.write(t.count, h[:]); err != nil {
			t.fail(err)
			return 0, nil, fmt.Errorf("%w: %w", ErrStorage, err)
		}
		t.push(rec{h: *h, hash: hash, work: new(big.Int).Add(tip.work, work)})
		if t.count%64 == 0 && t.synced() {
			t.prune()
		}
		return Extended, &Event{Tip: t.tipInfo()}, nil
	}

	// A branch: the headers from where it leaves the best chain to the
	// parent, lowest first, and the height it leaves at.
	var path []*node
	at := prev
	for {
		n, ok := t.side[at]
		if !ok {
			break
		}
		path = append(path, n)
		at = n.h.Prev()
	}
	fork, ok := t.find(at)
	if !ok {
		if t.failed.Load() {
			return 0, nil, ErrStorage
		}
		if len(path) > 0 {
			return 0, nil, ErrDeep // its branch's own start was let go
		}
		return 0, nil, ErrOrphan
	}
	for i, j := 0, len(path)-1; i < j; i, j = i+1, j-1 {
		path[i], path[j] = path[j], path[i]
	}
	if fork < t.held() {
		// Nothing at or below a checkpoint the chain has passed is replaced.
		return 0, nil, ErrCheckpoint
	}
	// Past the last checkpoint a branch is followed inside the window. With
	// checkpoints ahead it is followed from anywhere above the last one
	// passed: what this chain holds there is not known to be the chain yet.
	if (t.synced() && t.count-1-fork > t.window) || (t.base > 0 && fork+1 < t.base+chain.DAAContext) {
		return 0, nil, ErrDeep
	}
	if len(t.side) >= MaxBranch {
		return 0, nil, ErrFull
	}
	height := fork + 1 + uint32(len(path)) //nolint:gosec // bounded by MaxBranch
	parentWork := t.recent[fork-t.base].work
	if len(path) > 0 {
		parentWork = path[len(path)-1].work
	}
	work, err := t.check(h, hash, height, func(i uint32) chain.Ancestor {
		if i > fork {
			n := path[i-fork-1]
			return chain.Ancestor{Time: n.h.Time(), Bits: n.h.Bits(), Work: n.work}
		}
		return t.bestAt(i)
	}, true)
	if err != nil {
		return 0, nil, err
	}
	n := &node{rec: rec{h: *h, hash: hash, work: new(big.Int).Add(parentWork, work)}, height: height}
	t.side[hash] = n
	// The branch becomes the chain when it carries more work, or when it
	// reaches a checkpoint: check held this header to the checkpoint's hash,
	// and the best chain, which has no header at that height or it would be
	// this one, cannot be the chain however much work it shows.
	if _, mark := t.marks[height]; !mark && n.work.Cmp(tip.work) <= 0 {
		return Branched, nil, nil
	}
	ev, err := t.reorg(append(path, n), fork)
	if err != nil {
		delete(t.side, hash)
		return 0, nil, err
	}
	return Extended, ev, nil
}

// reorg makes branch, which leaves the best chain after height fork and
// carries more work, the best chain.
func (t *Tracker) reorg(branch []*node, fork uint32) (*Event, error) {
	data := make([]byte, 0, len(branch)*chain.Size)
	for _, n := range branch {
		data = append(data, n.h[:]...)
	}
	if err := t.log.write(fork+1, data); err != nil {
		// The file may hold neither chain whole now: nothing more is taken
		// or answered from it.
		t.fail(err)
		return nil, fmt.Errorf("%w: %w", ErrStorage, err)
	}
	old := append([]rec(nil), t.recent[fork+1-t.base:]...)
	ancestor, _ := t.info(fork)
	ev := &Reorg{Ancestor: ancestor}
	for i, r := range old {
		height := fork + 1 + uint32(i) //nolint:gosec // bounded by what is kept in memory
		t.dropIndex(r.hash, height)
		t.side[r.hash] = &node{rec: r, height: height}
		ev.Orphaned = append(ev.Orphaned, r.hash)
	}
	t.recent = t.recent[:fork+1-t.base]
	t.count = fork + 1
	for _, n := range branch {
		delete(t.side, n.hash)
		t.push(n.rec)
	}
	t.reorgs++
	ev.Tip = t.tipInfo()
	t.logger.Warn("the best chain changed", "ancestor", fork, "removed", len(old), "added", len(branch), "tip", ev.Tip.Hash.String())
	return &Event{Tip: ev.Tip, Reorg: ev}, nil
}

// prune lets go of branch headers too far behind the tip to matter. It is
// for a chain past its last checkpoint: before that a branch is kept until
// the chain passes the next one (push).
func (t *Tracker) prune() {
	tipH := t.count - 1
	for hash, n := range t.side {
		if n.height+t.window < tipH {
			delete(t.side, hash)
		}
	}
}

// info is the best chain's header at height, which is below t.count. False
// is a header that could not be read: storage failed.
func (t *Tracker) info(height uint32) (Info, bool) {
	if height >= t.base {
		r := t.recent[height-t.base]
		return Info{Height: height, Hash: r.hash, Header: r.h}, true
	}
	var h chain.Header
	if err := t.log.read(height, h[:]); err != nil {
		t.fail(err)
		return Info{}, false
	}
	return Info{Height: height, Hash: h.Hash(), Header: h}, true
}

// tipInfo is the tip, which is always in memory.
func (t *Tracker) tipInfo() Info {
	in, _ := t.info(t.count - 1)
	return in
}

func (t *Tracker) note(src string, out Outcome, err error) {
	s := t.sources[src]
	if s == nil {
		s = &SourceStats{Refused: map[string]uint64{}}
		t.sources[src] = s
	}
	s.Offered++
	s.Last = t.now()
	switch {
	case err != nil:
		s.Refused[Reason(err)]++
	case out == Extended:
		s.Extended++
	case out == Branched:
		s.Branched++
	default:
		s.Known++
	}
}

func (t *Tracker) notify(ev Event) {
	for ch := range t.subs {
		select {
		case ch <- ev:
		default:
			// A slow listener keeps the newest: drop its oldest.
			select {
			case <-ch:
			default:
			}
			select {
			case ch <- ev:
			default:
			}
		}
	}
}

// Report records what a source says of itself: the tip height it claims,
// and its last error (nil when it last worked).
func (t *Tracker) Report(src string, claimed uint32, err error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	s := t.sources[src]
	if s == nil {
		s = &SourceStats{Refused: map[string]uint64{}}
		t.sources[src] = s
	}
	if claimed != 0 {
		s.Claimed = claimed
	}
	s.Err = ""
	if err != nil {
		s.Err = err.Error()
	}
	s.Last = t.now()
}

// Subscribe returns a channel of new tips, and what stops it. A listener
// that falls behind loses the oldest events, never the newest.
func (t *Tracker) Subscribe() (<-chan Event, func()) {
	ch := make(chan Event, 16)
	t.mu.Lock()
	t.subs[ch] = struct{}{}
	t.mu.Unlock()
	return ch, func() {
		t.mu.Lock()
		if _, ok := t.subs[ch]; ok {
			delete(t.subs, ch)
			close(ch)
		}
		t.mu.Unlock()
	}
}

// Ready reports whether the chain has passed the profile's last checkpoint
// and carries its minimum work, and storage has not failed. Otherwise
// nothing it answers should be relied on, and a server says so instead of
// answering.
func (t *Tracker) Ready() bool {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.ready()
}

func (t *Tracker) ready() bool {
	if t.failed.Load() || !t.synced() {
		return false
	}
	if t.p.MinWork != nil && t.recent[len(t.recent)-1].work.Cmp(t.p.MinWork) < 0 {
		return false
	}
	return true
}

// Tip is the best chain's last header.
func (t *Tracker) Tip() Info {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.tipInfo()
}

// Work is the best chain's cumulative work.
func (t *Tracker) Work() *big.Int {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return new(big.Int).Set(t.recent[len(t.recent)-1].work)
}

// ByHeight is the best chain's header at height. False from a tracker that
// is Ready means the chain has none; from one that is not, nothing.
func (t *Tracker) ByHeight(height uint32) (Info, bool) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	if height >= t.count {
		return Info{}, false
	}
	return t.info(height)
}

// ByHash is the best chain's header with hash. A header on a branch is not
// found: nothing should be verified against it. False from a tracker that
// is Ready means the chain has none; from one that is not, nothing.
func (t *Tracker) ByHash(hash chain.Hash) (Info, bool) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	h, ok := t.find(hash)
	if !ok {
		return Info{}, false
	}
	return t.info(h)
}

// Holds reports whether the tracker keeps the header with hash, on the
// best chain or on a branch. A source uses it to tell a header it need not
// offer again; nothing is verified against a header on a branch.
func (t *Tracker) Holds(hash chain.Hash) bool {
	t.mu.RLock()
	defer t.mu.RUnlock()
	if _, ok := t.find(hash); ok {
		return true
	}
	_, ok := t.side[hash]
	return ok
}

// Headers returns up to count headers of the best chain from height on, 80
// bytes each.
func (t *Tracker) Headers(height, count uint32) []byte {
	t.mu.RLock()
	defer t.mu.RUnlock()
	if height >= t.count {
		return nil
	}
	if count > t.count-height {
		count = t.count - height
	}
	buf := make([]byte, int(count)*chain.Size)
	if err := t.log.read(height, buf); err != nil {
		t.fail(err)
		return nil
	}
	return buf
}

// ErrNotReady is a tracker that cannot say: it has not passed its last
// checkpoint yet, or its storage failed.
var ErrNotReady = errors.New("tracker: the chain has not reached the last checkpoint yet, or storage failed")

// Verify reports whether root is the merkle root of the best chain's
// header at height. False with a nil error is "no": the height is not
// held, or its root is another. ErrNotReady is "cannot say yet".
func (t *Tracker) Verify(root chain.Hash, height uint32) (bool, error) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	if !t.ready() {
		return false, ErrNotReady
	}
	if height >= t.count {
		return false, nil
	}
	in, ok := t.info(height)
	if !ok {
		return false, ErrNotReady
	}
	h := in.Header
	return h.Root() == root, nil
}

// Stats is the tracker's state for an operator.
type Stats struct {
	Network string
	Ready   bool
	Tip     Info
	Work    *big.Int
	Reorgs  uint64
	Branch  int // headers kept on branches
	// Passed is how many of the profile's checkpoints the chain holds.
	Passed int
	// Failed is set when storage failed.
	Failed  bool
	Sources map[string]SourceStats
}

// Stats returns a copy of the tracker's state.
func (t *Tracker) Stats() Stats {
	t.mu.RLock()
	defer t.mu.RUnlock()
	s := Stats{
		Network: t.p.Name, Ready: t.ready(), Tip: t.tipInfo(), Reorgs: t.reorgs, Branch: len(t.side),
		Passed: t.passed, Failed: t.failed.Load(),
		Work: new(big.Int).Set(t.recent[len(t.recent)-1].work), Sources: map[string]SourceStats{},
	}
	for name, src := range t.sources {
		c := *src
		c.Refused = map[string]uint64{}
		for k, v := range src.Refused {
			c.Refused[k] = v
		}
		s.Sources[name] = c
	}
	return s
}
