package source

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/lightwebinc/bheader/chain"
	"github.com/lightwebinc/bheader/tracker"
)

// wocLatest is how many of the newest headers one poll asks for. The API
// refuses a count of 100 or more.
const wocLatest = 99

// A catch-up reads at most the files and bytes the heights it can be
// missing need. Those are reckoned from the time in the tracker's tip: four
// times the blocks ten-minute spacing gives since then, plus wocSlack
// headers, in files of at least wocFile headers, and wocFiles files more.
// It stops a broken or hostile file list from making the host download
// without end.
const (
	wocSlack = 4000
	wocFile  = 2000
	wocFiles = 8
)

// A catch-up that fails (the listed files do not connect, a gap, a refusal)
// is not tried again at every poll: the file list is asked again after
// wocRetry, then twice as long each time up to wocRetryMax. The newest
// headers are still asked for at every poll.
const (
	wocRetry    = time.Minute
	wocRetryMax = 16 * time.Minute
)

// WhatsOnChain follows the WhatsOnChain API, which runs nodes of its own and
// serves headers in two forms: the newest at
// <Base>/block/headers/latest?count=N, and every height in files listed at
// <Base>/block/headers/resources. It is a kind of its own because no
// chaintracks route reaches those nodes: a host that follows it beside the
// chaintracks services follows one more operator.
//
// Each poll asks for the newest headers only. When they do not connect to
// what the tracker holds, the tracker is further behind than they reach,
// and the listed files are read from the tracker's tip up.
//
// A listed file is fetched only from the folder Base names, compared as
// text: Base must be spelled as the API spells its own file URLs (scheme,
// host and path, for example https://api.whatsonchain.com/v1/bsv/main), or
// every file is refused as outside it.
type WhatsOnChain struct {
	// Label is the source's name. Empty is "woc".
	Label string
	// Base is the API's base for one network, for example
	// https://api.whatsonchain.com/v1/bsv/main, spelled as the API spells
	// the file URLs it lists.
	Base string
	// Client makes the requests. Nil is a client with a 5 min timeout (a
	// file is up to 10,001 headers).
	Client *http.Client
	// Poll is how often the newest headers are asked for. Zero is 30 s.
	Poll time.Duration
	// Pace is the wait before each file request, so a catch-up stays
	// under the API's limit for callers without a key (three requests a
	// second). Zero is 400 ms. A file the API answers 429 for is asked
	// again after 5 Paces, then twice as long each time, six times at most.
	Pace time.Duration

	// now is the clock; nil is time.Now. retryAt and retry are when a
	// failed catch-up may be tried again and the wait after the next
	// failure. Only Run's goroutine uses them.
	now     func() time.Time
	retryAt time.Time
	retry   time.Duration
}

func (w *WhatsOnChain) clock() time.Time {
	if w.now != nil {
		return w.now()
	}
	return time.Now()
}

// Name is the source's label.
func (w *WhatsOnChain) Name() string {
	if w.Label != "" {
		return w.Label
	}
	return "woc"
}

// Run follows the API until ctx ends.
func (w *WhatsOnChain) Run(ctx context.Context, t *tracker.Tracker) error {
	client := w.Client
	if client == nil {
		client = &http.Client{Timeout: 5 * time.Minute}
	}
	poll := w.Poll
	if poll == 0 {
		poll = 30 * time.Second
	}
	base := strings.TrimRight(w.Base, "/")
	tick := time.NewTicker(poll)
	defer tick.Stop()
	for {
		claimed, err := w.sync(ctx, client, base, t)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		t.Report(w.Name(), claimed, err)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
		}
	}
}

// sync offers the tracker the newest headers, reading the files first when
// the tracker is too far behind for them to connect. It returns the height
// of the newest header, once the tracker holds it.
func (w *WhatsOnChain) sync(ctx context.Context, client *http.Client, base string, t *tracker.Tracker) (uint32, error) {
	data, err := get(ctx, client, fmt.Sprintf("%s/block/headers/latest?count=%d", base, wocLatest), maxBody)
	if err != nil {
		return 0, err
	}
	if len(data) == 0 || len(data)%chain.Size != 0 {
		return 0, fmt.Errorf("%s: the newest headers are %d bytes, not a run of 80-byte headers", host(base), len(data))
	}
	n, _, err := t.OfferAll(data, w.Name())
	if errors.Is(err, tracker.ErrOrphan) && n == 0 {
		if now := w.clock(); now.Before(w.retryAt) {
			return 0, fmt.Errorf("the newest headers do not connect; the file list is asked again after %s", w.retryAt.UTC().Format(time.RFC3339))
		}
		err = w.catchUp(ctx, client, base, t)
		if err == nil {
			_, _, err = t.OfferAll(data, w.Name())
		}
		if err != nil && ctx.Err() == nil {
			w.retry = min(max(2*w.retry, wocRetry), wocRetryMax)
			w.retryAt = w.clock().Add(w.retry)
		}
		if err != nil && !errors.Is(err, tracker.ErrOrphan) {
			return 0, err
		}
	}
	if err == nil {
		w.retry, w.retryAt = 0, time.Time{}
	}
	if err != nil {
		return 0, fmt.Errorf("a header was refused (%s)", tracker.Reason(err))
	}
	newest := chain.Header(data[len(data)-chain.Size:])
	if in, held := t.ByHash(newest.Hash()); held {
		return in.Height, nil
	}
	return 0, nil
}

// wocRange reads a file name of the form <first>_<last>_headers.bin, both
// heights included. Any other name is a file of the newest headers, whose
// first height is not said.
func wocRange(name string) (first, last uint32, ok bool) {
	rest, found := strings.CutSuffix(name, "_headers.bin")
	if !found {
		return 0, 0, false
	}
	a, b, found := strings.Cut(rest, "_")
	if !found {
		return 0, 0, false
	}
	f, err1 := strconv.ParseUint(a, 10, 32)
	l, err2 := strconv.ParseUint(b, 10, 32)
	if err1 != nil || err2 != nil || l < f {
		return 0, 0, false
	}
	return uint32(f), uint32(l), true
}

// catchUp offers the tracker every listed file from its tip up.
func (w *WhatsOnChain) catchUp(ctx context.Context, client *http.Client, base string, t *tracker.Tracker) error {
	pace := w.Pace
	if pace == 0 {
		pace = 400 * time.Millisecond
	}
	raw, err := get(ctx, client, base+"/block/headers/resources", 1<<20)
	if err != nil {
		return err
	}
	var index struct {
		Files []string `json:"files"`
	}
	if err := json.Unmarshal(raw, &index); err != nil {
		return fmt.Errorf("the file list: %w", err)
	}
	// A listed file is fetched from the API's own folder only: the list is
	// the source's answer, and it does not choose where this host connects.
	folder := base + "/block/headers/"
	tip := t.Tip()
	since := int64(0)
	if at := int64(tip.Header.Time()); w.clock().Unix() > at {
		since = w.clock().Unix() - at
	}
	need := uint64(since)/600*4 + wocSlack
	maxFiles, budget := need/wocFile+wocFiles, (need+wocFile)*chain.Size
	files := uint64(0)
	for _, f := range index.Files {
		name, inFolder := strings.CutPrefix(f, folder)
		if !inFolder || name == "" || strings.ContainsAny(name, "/\\#") {
			return fmt.Errorf("%s: the file list names a file outside %s", host(base), "/block/headers/")
		}
		next := t.Tip().Height + 1
		first, last, ranged := wocRange(name)
		if ranged && last < next {
			continue
		}
		if ranged && first > next {
			return fmt.Errorf("%s: the file list skips from height %d to %d", host(base), next, first)
		}
		if files == maxFiles || budget == 0 {
			return fmt.Errorf("%s: the file list asks for more than %d files or %d bytes from height %d", host(base), maxFiles, (need+wocFile)*chain.Size, next)
		}
		files++
		data, err := w.file(ctx, client, f, pace, int64(min(budget, maxBody)))
		if err != nil {
			return err
		}
		budget -= uint64(len(data))
		skip := 0
		if ranged {
			skip = int(next-first) * chain.Size
		}
		if skip > len(data) {
			return fmt.Errorf("%s: %s is shorter than its name says", host(base), name)
		}
		if _, _, err := t.OfferAll(data[skip:skip+(len(data)-skip)/chain.Size*chain.Size], w.Name()); err != nil {
			return fmt.Errorf("%s: a header was refused (%s)", name, tracker.Reason(err))
		}
	}
	return nil
}

// file fetches one listed file after a pace, and again, waiting longer each
// time, while the API answers that it is asked too often.
func (w *WhatsOnChain) file(ctx context.Context, client *http.Client, url string, pace time.Duration, limit int64) ([]byte, error) {
	wait := pace
	for tries := 0; ; tries++ {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(wait):
		}
		data, err := get(ctx, client, url, limit)
		var se *statusError
		if err == nil || !errors.As(err, &se) || se.code != http.StatusTooManyRequests || tries == 6 {
			return data, err
		}
		wait = 5 * pace << tries
	}
}
