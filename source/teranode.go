package source

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/lightwebinc/bheader/chain"
	"github.com/lightwebinc/bheader/tracker"
)

// Teranode follows a Teranode node's asset service (its HTTP API, port 8090
// in the node's own layout, under /api/v1). It is a kind of its own because
// it asks the node, not a service that follows one: a host that follows it
// beside a chaintracks service reads the chain from one more process.
//
// Each round asks the node for its best header, then, while the tracker is
// behind it, for the headers from the common ancestor of the two chains up
// to that header (headers_from_common_ancestor), naming the tracker's chain
// by a block locator. The answer starts at the ancestor, oldest first, so a
// tracker on a branch is brought onto the node's chain the same way as one
// that is merely behind. A fork longer than one answer is read on from the
// last header of the previous answer, which is named first in the next
// locator: the tracker keeps such a fork on a branch until it has more work,
// and the best chain alone would name the ancestor again.
type Teranode struct {
	// Label is the source's name. Empty is "teranode".
	Label string
	// Base is the asset service's API base, for example
	// http://127.0.0.1:8090/api/v1.
	Base string
	// Client makes the requests. Nil is a client with a 30 s timeout.
	Client *http.Client
	// Poll is how often the node is asked. Zero is 10 s.
	Poll time.Duration
	// Batch is how many headers one request asks for. Zero is 2000. A
	// node that refuses the count is asked for half, down to 100.
	Batch uint32
}

// Name is the source's label.
func (s *Teranode) Name() string {
	if s.Label != "" {
		return s.Label
	}
	return "teranode"
}

// Run follows the node until ctx ends.
func (s *Teranode) Run(ctx context.Context, t *tracker.Tracker) error {
	client := s.Client
	if client == nil {
		client = &http.Client{Timeout: 30 * time.Second}
	}
	poll := s.Poll
	if poll == 0 {
		poll = 10 * time.Second
	}
	base := strings.TrimRight(s.Base, "/")
	tick := time.NewTicker(poll)
	defer tick.Stop()
	for {
		claimed, err := s.sync(ctx, client, base, t)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		t.Report(s.Name(), claimed, err)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
		}
	}
}

// best is the node's answer for its best header: the fields this source
// reads.
type best struct {
	Hash   string `json:"hash"`
	Height uint32 `json:"height"`
}

// teranodeRounds bounds the requests of one round, so a node that keeps
// answering with something new cannot hold the source in one round for
// ever: 1,000 requests of Batch headers each (2,000,000 at the default).
const teranodeRounds = 1000

// sync brings the tracker up to the node's best header, and returns the
// height the node says it is at.
func (s *Teranode) sync(ctx context.Context, client *http.Client, base string, t *tracker.Tracker) (uint32, error) {
	b, err := get(ctx, client, base+"/bestblockheader/json", 64<<10)
	if err != nil {
		return 0, err
	}
	var top best
	if err := json.Unmarshal(b, &top); err != nil {
		return 0, fmt.Errorf("%s: best header: %w", host(base), err)
	}
	target, err := chain.ParseHash(top.Hash)
	if err != nil {
		return 0, fmt.Errorf("%s: best header: %w", host(base), err)
	}
	batch := s.Batch
	if batch == 0 {
		batch = 2000
	}
	// last is the last header of the previous answer: where a fork longer
	// than one answer is read on from.
	var last string
	for range teranodeRounds {
		// Held on the best chain, or on a branch with less work (a node
		// that follows a weaker chain): nothing more to offer.
		if t.Holds(target) {
			return top.Height, nil
		}
		url := fmt.Sprintf("%s/headers_from_common_ancestor/%s?block_locator_hashes=%s%s&n=%d", base, target, last, locator(t), batch)
		data, err := get(ctx, client, url, maxBody)
		if err != nil && refusedSize(err) && batch > minBatch {
			batch = max(minBatch, batch/2)
			continue
		}
		if err != nil {
			return top.Height, err
		}
		if len(data) == 0 {
			return top.Height, errors.New("the node answered no headers")
		}
		_, fresh, err := t.OfferAll(data, s.Name())
		if err != nil {
			return top.Height, fmt.Errorf("a header was refused (%s)", tracker.Reason(err))
		}
		end := chain.Header(data[len(data)-chain.Size:])
		last = end.Hash().String()
		// Nothing new, and still not at the node's header: the node keeps
		// answering with headers already held. Left until the next round.
		if fresh == 0 {
			if t.Holds(target) {
				return top.Height, nil
			}
			return top.Height, errors.New("the node's answer brought nothing new")
		}
	}
	return top.Height, nil
}

// locator names the tracker's best chain for a node to find the common
// ancestor by (locatorHashes), written as one string of hex hashes.
func locator(t *tracker.Tracker) string {
	var b strings.Builder
	for _, h := range locatorHashes(t) {
		b.WriteString(h.String())
	}
	return b.String()
}

// locatorHashes names the tracker's best chain: the ten newest hashes, then
// hashes twice as far apart each time, down to genesis.
func locatorHashes(t *tracker.Tracker) []chain.Hash {
	tip := t.Tip().Height
	var out []chain.Hash
	step := uint32(1)
	for h, n := int64(tip), 0; ; n++ {
		if info, ok := t.ByHeight(uint32(h)); ok { //nolint:gosec // h is between 0 and tip
			out = append(out, info.Hash)
		}
		if h == 0 {
			break
		}
		if n >= 10 {
			step *= 2
		}
		h -= int64(step)
		if h < 0 {
			h = 0
		}
	}
	return out
}
