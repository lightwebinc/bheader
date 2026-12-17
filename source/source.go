// Package source brings headers to a tracker from somewhere else. A source
// only proposes: the tracker checks every header it is offered, so what a
// source can affect is how soon the tracker learns of a header, never what
// the tracker holds.
package source

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/lightwebinc/bheader/chain"
	"github.com/lightwebinc/bheader/tracker"
)

// Source feeds one tracker until its context ends.
type Source interface {
	// Name is the label the tracker counts the source by.
	Name() string
	// Run feeds t. It returns when ctx ends, or when the source has
	// nothing more to give (a bulk source).
	Run(ctx context.Context, t *tracker.Tracker) error
}

// maxBody bounds what one answer may be: 10,000 headers, or a bulk file.
const maxBody = 64 << 20

// host is the part of a source's URL that an error may name. A source's
// URL can carry what its operator gave it to be let in (user and password,
// a key in the path or the query), and what a source failed with is shown
// to every caller of /v1/sources: an error names the host and nothing else.
func host(raw string) string {
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" {
		return "the source"
	}
	return u.Host
}

// plain takes the URL out of an error of net/http, which quotes the whole
// of it.
func plain(err error) error {
	var ue *url.Error
	if errors.As(err, &ue) {
		return fmt.Errorf("%s %s: %w", strings.ToLower(ue.Op), host(ue.URL), ue.Err)
	}
	return err
}

func get(ctx context.Context, c *http.Client, url string, limit int64) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, plain(err)
	}
	resp, err := c.Do(req)
	if err != nil {
		return nil, plain(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		return nil, &statusError{host: host(url), code: resp.StatusCode}
	}
	b, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if err != nil {
		return nil, plain(err)
	}
	if int64(len(b)) > limit {
		return nil, fmt.Errorf("%s: answer over %d bytes", host(url), limit)
	}
	return b, nil
}

// statusError is an answer that is not 200.
type statusError struct {
	host string
	code int
}

func (e *statusError) Error() string { return fmt.Sprintf("%s: status %d", e.host, e.code) }

// refusedSize reports whether err is a service refusing the request itself
// (400, 413 or 422), which is how a service answers a count past its own
// limit.
func refusedSize(err error) bool {
	var se *statusError
	if !errors.As(err, &se) {
		return false
	}
	return se.code == http.StatusBadRequest || se.code == http.StatusRequestEntityTooLarge || se.code == http.StatusUnprocessableEntity
}

// minBatch is the smallest count a follower asks for before it takes a
// refusal as the service's answer.
const minBatch = 100

// Chaintracks follows a service that speaks the chaintracks v2 routes:
// another bheaderd, a chaintracks server, or a broadcaster that serves them.
// It asks for the headers above the tracker's tip, listens to the service's
// tip stream, and asks again when the stream names a header the tracker
// does not hold.
type Chaintracks struct {
	// Label is the source's name. Empty is "chaintracks".
	Label string
	// Base is the routes' base, for example http://127.0.0.1:8090/chaintracks/v2.
	Base string
	// Client makes the requests. Nil is a client with a 30 s timeout for
	// requests; the stream has none.
	Client *http.Client
	// Poll is how often the service is asked when its stream is silent or
	// down. Zero is 30 s.
	Poll time.Duration
	// Batch is how many headers one request asks for. Zero is 2000. A
	// service that refuses the count is asked for half, down to 100, and
	// the smaller count is kept for Regrow.
	Batch uint32
	// Regrow is how long a smaller count is kept before Batch is asked for
	// again, so one refusal does not keep the follower small for good.
	// Zero is an hour.
	Regrow time.Duration

	// took is the count the service accepted after it refused a larger
	// one, and tookAt when it refused. Only Run's goroutine uses them.
	took   uint32
	tookAt time.Time
}

// claimedHeight reads a /height answer: {"height": N} as this daemon
// answers it, or a {"status", "value"} envelope whose value is that object
// or the bare number. Anything else is 0, "not said".
func claimedHeight(b []byte) uint32 {
	var v struct {
		Height uint32          `json:"height"`
		Value  json.RawMessage `json:"value"`
	}
	if json.Unmarshal(b, &v) != nil {
		return 0
	}
	if v.Height != 0 || len(v.Value) == 0 {
		return v.Height
	}
	var obj struct {
		Height uint32 `json:"height"`
	}
	if json.Unmarshal(v.Value, &obj) == nil && obj.Height != 0 {
		return obj.Height
	}
	var n uint32
	if json.Unmarshal(v.Value, &n) == nil {
		return n
	}
	return 0
}

// Name is the source's label.
func (c *Chaintracks) Name() string {
	if c.Label != "" {
		return c.Label
	}
	return "chaintracks"
}

// errDiverged is a service whose chain leaves the tracker's further back
// than the tracker follows, or shares nothing with it.
var errDiverged = errors.New("the service's chain leaves this one too far back to follow")

// Run follows the service until ctx ends.
func (c *Chaintracks) Run(ctx context.Context, t *tracker.Tracker) error {
	client := c.Client
	if client == nil {
		client = &http.Client{Timeout: 30 * time.Second}
	}
	poll := c.Poll
	if poll == 0 {
		poll = 30 * time.Second
	}
	base := strings.TrimRight(c.Base, "/")
	wake := make(chan struct{}, 1)
	go c.listen(ctx, base, t, wake)
	tick := time.NewTicker(poll)
	defer tick.Stop()
	for {
		claimed, err := c.sync(ctx, client, base, t)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		t.Report(c.Name(), claimed, err)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-wake:
		case <-tick.C:
		}
	}
}

// sync offers the tracker what the service has above the tracker's tip, and
// returns the height the service says it is at.
func (c *Chaintracks) sync(ctx context.Context, client *http.Client, base string, t *tracker.Tracker) (uint32, error) {
	batch := c.Batch
	if batch == 0 {
		batch = 2000
	}
	regrow := c.Regrow
	if regrow == 0 {
		regrow = time.Hour
	}
	if c.took != 0 && time.Since(c.tookAt) >= regrow {
		c.took = 0
	}
	if c.took != 0 && c.took < batch {
		batch = c.took
	}
	var claimed uint32
	if b, err := get(ctx, client, base+"/height", 4096); err == nil {
		claimed = claimedHeight(b)
	}
	from := t.Tip().Height + 1
	// Caught up with what the service says it has: nothing to ask for.
	if claimed != 0 && from > claimed {
		return claimed, nil
	}
	back := uint32(0)
	idle, again := 0, false
	for {
		tip := t.Tip().Height
		data, err := get(ctx, client, fmt.Sprintf("%s/headers?height=%d&count=%d", base, from, batch), maxBody)
		if err != nil && refusedSize(err) && batch > minBatch {
			batch = max(minBatch, batch/2)
			c.took, c.tookAt = batch, time.Now()
			continue
		}
		if err != nil {
			return claimed, err
		}
		if len(data) == 0 {
			return claimed, nil
		}
		n, fresh, err := t.OfferAll(data, c.Name())
		switch {
		case err == nil:
		case errors.Is(err, tracker.ErrOrphan) && n == 0:
			// The service's chain leaves this one at or below the tip: ask
			// from further back, twice as far each time. A tracker past its
			// checkpoints follows a branch inside its window only; one that
			// is not may have been fed another chain, and goes back as far
			// as it holds.
			if back >= tip || (t.Ready() && back >= tracker.DefaultWindow) {
				return claimed, errDiverged
			}
			back = max(1, 2*back)
			if back > tip {
				back = tip
			}
			from = tip + 1 - back
			continue
		case errors.Is(err, tracker.ErrOrphan) && !again:
			// The service's chain changed between two headers of one
			// answer: ask once more from the tip.
			again = true
			from, back = t.Tip().Height+1, 0
			continue
		default:
			return claimed, fmt.Errorf("a header was refused (%s)", tracker.Reason(err))
		}
		// An answer with nothing new is expected below the tracker's tip
		// (after asking from further back), where another source brought
		// the same headers first, and where the tracker keeps them on a
		// branch. It is not expected for ever: a service that answers a
		// height with another height's headers, or keeps answering with
		// headers already held, is left until the next round.
		if fresh == 0 {
			first := chain.Header(data[:chain.Size])
			if in, held := t.ByHash(first.Hash()); held && in.Height != from {
				return claimed, fmt.Errorf("the service answered height %d with the header at height %d", from, in.Height)
			}
			if from > tip {
				if idle++; idle > 1+tracker.MaxBranch/int(batch) {
					return claimed, errors.New("the service keeps answering with headers already held")
				}
			}
		} else {
			idle = 0
		}
		from += uint32(n) //nolint:gosec // at most a batch
		// Another source, the bulk files above all, has brought the tracker
		// past this answer along the same chain: ask on from the tracker's
		// tip, not through headers it holds. Only where the answer's last
		// header is on the tracker's best chain, and not while asking from
		// further back for where a branch leaves it.
		if fresh == 0 && back == 0 {
			last := chain.Header(data[(n-1)*chain.Size : n*chain.Size])
			if now := t.Tip().Height; from <= now {
				if in, ok := t.ByHeight(from - 1); ok && in.Hash == last.Hash() {
					from = now + 1
				}
			}
		}
		if claimed != 0 && from > claimed {
			return claimed, nil
		}
	}
}

// listen reads the service's tip stream and wakes the follower when it
// names a header the tracker does not hold. It reconnects until ctx ends.
func (c *Chaintracks) listen(ctx context.Context, base string, t *tracker.Tracker, wake chan<- struct{}) {
	client := &http.Client{} // a stream has no deadline
	if c.Client != nil {
		cp := *c.Client
		cp.Timeout = 0
		client = &cp
	}
	for ctx.Err() == nil {
		c.stream(ctx, client, base, t, wake)
		select {
		case <-ctx.Done():
		case <-time.After(5 * time.Second):
		}
	}
}

func (c *Chaintracks) stream(ctx context.Context, client *http.Client, base string, t *tracker.Tracker, wake chan<- struct{}) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/tip/stream", nil)
	if err != nil {
		return
	}
	req.Header.Set("Accept", "text/event-stream")
	resp, err := client.Do(req)
	if err != nil {
		return
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return
	}
	sc := bufio.NewScanner(resp.Body)
	sc.Buffer(make([]byte, 0, 4096), 1<<16)
	for sc.Scan() {
		data, ok := strings.CutPrefix(sc.Text(), "data:")
		if !ok {
			continue
		}
		var v struct {
			Hash string `json:"hash"`
		}
		if json.Unmarshal([]byte(strings.TrimSpace(data)), &v) != nil {
			continue
		}
		hash, err := chain.ParseHash(v.Hash)
		if err != nil {
			continue
		}
		if _, held := t.ByHash(hash); !held {
			select {
			case wake <- struct{}{}:
			default:
			}
		}
	}
}

// Bulk reads a network's headers from static files: an index,
// <Base>/<network>NetBlockHeaders.json, and the files it lists, each a run
// of 80-byte headers from a first height. It is how a tracker with nothing
// catches up in seconds. It runs once and returns.
type Bulk struct {
	// Label is the source's name. Empty is "bulk".
	Label string
	// Base is the folder's URL.
	Base string
	// Client makes the requests. Nil is a client with a 5 min timeout.
	Client *http.Client
}

// Name is the source's label.
func (b *Bulk) Name() string {
	if b.Label != "" {
		return b.Label
	}
	return "bulk"
}

// Run offers the tracker every listed header above its tip, and returns.
func (b *Bulk) Run(ctx context.Context, t *tracker.Tracker) error {
	err := b.run(ctx, t)
	if ctx.Err() == nil {
		t.Report(b.Name(), 0, err)
	}
	return err
}

func (b *Bulk) run(ctx context.Context, t *tracker.Tracker) error {
	client := b.Client
	if client == nil {
		client = &http.Client{Timeout: 5 * time.Minute}
	}
	base := strings.TrimRight(b.Base, "/")
	raw, err := get(ctx, client, base+"/"+t.Params().Name+"NetBlockHeaders.json", 1<<20)
	if err != nil {
		return err
	}
	var index struct {
		Files []struct {
			FileName    string `json:"fileName"`
			FirstHeight uint32 `json:"firstHeight"`
			Count       uint32 `json:"count"`
		} `json:"files"`
	}
	if err := json.Unmarshal(raw, &index); err != nil {
		return fmt.Errorf("the index: %w", err)
	}
	for _, f := range index.Files {
		next := t.Tip().Height + 1
		if f.Count == 0 || f.FirstHeight+f.Count <= next {
			continue
		}
		if f.FirstHeight > next {
			return fmt.Errorf("the index skips from height %d to %d", next, f.FirstHeight)
		}
		if strings.ContainsAny(f.FileName, "/\\?#") || f.FileName == "" {
			return fmt.Errorf("the index names a file %q", f.FileName)
		}
		data, err := get(ctx, client, base+"/"+f.FileName, maxBody)
		if err != nil {
			return err
		}
		skip := int(next-f.FirstHeight) * chain.Size
		if skip > len(data) {
			return fmt.Errorf("%s is shorter than the index says", f.FileName)
		}
		if _, _, err := t.OfferAll(data[skip:len(data)/chain.Size*chain.Size], b.Name()); err != nil {
			return fmt.Errorf("%s: a header was refused (%s)", f.FileName, tracker.Reason(err))
		}
		t.Report(b.Name(), f.FirstHeight+f.Count-1, nil)
	}
	return nil
}
