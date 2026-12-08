// Package api serves a tracker over HTTP in the three shapes its consumers
// already speak: the native /v1 routes, the chaintracks v2 routes with
// their event streams, and the legacy chaintracks routes a wallet's
// "ChainTracks URL" setting calls.
//
// Two answers are kept apart everywhere: 404 is "this chain has no such
// header", and 503 is "this tracker cannot say" (it has not passed its last
// checkpoint yet, or its storage failed). A caller that verifies a proof
// must never read the second as the first.
package api

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/lightwebinc/bheader/chain"
	"github.com/lightwebinc/bheader/tracker"
)

// MaxHeaders is the most headers one request is answered with.
const MaxHeaders = 10000

// keepalive is how often an idle event stream is sent a comment, so a
// proxy between does not close it.
const keepalive = 15 * time.Second

// DefaultMaxStreams is how many event streams are served at once.
const DefaultMaxStreams = 256

// streamWrite is how long one event may take to be written to a listener
// before the stream is closed: a listener that does not read holds nothing.
const streamWrite = 10 * time.Second

// Server serves one tracker.
type Server struct {
	// Tracker answers every route.
	Tracker *tracker.Tracker
	// CORS, when set, is sent as Access-Control-Allow-Origin (usually "*"),
	// so a wallet in a browser can call the routes.
	CORS string
	// Version is reported at /healthz.
	Version string
	// MaxStreams is how many event streams are served at once; one more is
	// answered 503. Zero is DefaultMaxStreams.
	MaxStreams int

	streams atomic.Int64
}

// chaintracksPrefixes are where the chaintracks v2 routes are served: the
// path a broadcaster serves them at, the path a standalone chaintracks
// server does, and the shorter prefix overlay-bridge used.
var chaintracksPrefixes = []string{"/chaintracks/v2", "/v2", "/chaintracks"}

// Handler is the server's routes.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()

	// Native.
	mux.HandleFunc("GET /v1/tip", s.ready(func(w http.ResponseWriter, _ *http.Request) {
		tip := s.Tracker.Tip()
		writeJSON(w, http.StatusOK, map[string]any{"hash": tip.Hash.String(), "height": tip.Height, "known": true})
	}))
	mux.HandleFunc("GET /v1/root/{height}", s.ready(func(w http.ResponseWriter, r *http.Request) {
		height, ok := parseHeight(w, r.PathValue("height"))
		if !ok {
			return
		}
		in, ok := s.Tracker.ByHeight(height)
		if !ok {
			if s.unsure(w) {
				return
			}
			writeJSON(w, http.StatusNotFound, map[string]any{"height": height})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"height": height, "merkleRoot": in.Header.Root().String(), "known": true})
	}))
	mux.HandleFunc("GET /v1/header/height/{height}", s.ready(func(w http.ResponseWriter, r *http.Request) {
		height, ok := parseHeight(w, r.PathValue("height"))
		if !ok {
			return
		}
		in, ok := s.Tracker.ByHeight(height)
		if !ok {
			if s.unsure(w) {
				return
			}
			writeJSON(w, http.StatusNotFound, map[string]any{"height": height})
			return
		}
		writeJSON(w, http.StatusOK, native(in))
	}))
	mux.HandleFunc("GET /v1/header/{hash}", s.ready(func(w http.ResponseWriter, r *http.Request) {
		hash, err := chain.ParseHash(r.PathValue("hash"))
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": "hash"})
			return
		}
		in, ok := s.Tracker.ByHash(hash)
		if !ok {
			if s.unsure(w) {
				return
			}
			writeJSON(w, http.StatusNotFound, map[string]any{"hash": hash.String()})
			return
		}
		writeJSON(w, http.StatusOK, native(in))
	}))
	mux.HandleFunc("GET /v1/tip/stream", func(w http.ResponseWriter, r *http.Request) {
		s.stream(w, r, true, func(ev tracker.Event) any {
			m := map[string]any{"hash": ev.Tip.Hash.String(), "height": ev.Tip.Height, "known": true}
			if ev.Reorg != nil {
				m["ancestor"] = ev.Reorg.Ancestor.Height
				m["removed"] = hashes(ev.Reorg.Orphaned)
			}
			return m
		})
	})
	mux.HandleFunc("GET /v1/sources", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, s.status())
	})

	// chaintracks v2.
	for _, p := range chaintracksPrefixes {
		mux.HandleFunc("GET "+p+"/network", func(w http.ResponseWriter, _ *http.Request) {
			writeJSON(w, http.StatusOK, map[string]any{"network": s.Tracker.Params().Name})
		})
		mux.HandleFunc("GET "+p+"/height", s.ready(func(w http.ResponseWriter, _ *http.Request) {
			writeJSON(w, http.StatusOK, map[string]any{"height": s.Tracker.Tip().Height})
		}))
		mux.HandleFunc("GET "+p+"/tip", s.ready(func(w http.ResponseWriter, _ *http.Request) {
			tip := s.Tracker.Tip()
			w.Header().Set("X-Block-Height", strconv.FormatUint(uint64(tip.Height), 10))
			writeJSON(w, http.StatusOK, blockHeader(tip))
		}))
		mux.HandleFunc("GET "+p+"/tip.bin", s.ready(func(w http.ResponseWriter, _ *http.Request) {
			writeBinary(w, s.Tracker.Tip())
		}))
		mux.HandleFunc("GET "+p+"/tip/stream", func(w http.ResponseWriter, r *http.Request) {
			s.stream(w, r, true, func(ev tracker.Event) any { return blockHeader(ev.Tip) })
		})
		mux.HandleFunc("GET "+p+"/reorg/stream", func(w http.ResponseWriter, r *http.Request) {
			s.stream(w, r, false, func(ev tracker.Event) any {
				if ev.Reorg == nil {
					return nil
				}
				return map[string]any{
					"orphanedHashes": hashes(ev.Reorg.Orphaned),
					"commonAncestor": blockHeader(ev.Reorg.Ancestor),
					"newTip":         blockHeader(ev.Reorg.Tip),
					"depth":          len(ev.Reorg.Orphaned),
				}
			})
		})
		// One pattern serves both the JSON route and its ".bin" twin: the
		// last path element is "<height>" or "<height>.bin".
		mux.HandleFunc("GET "+p+"/header/height/{height}", s.ready(func(w http.ResponseWriter, r *http.Request) {
			arg, bin := strings.CutSuffix(r.PathValue("height"), ".bin")
			height, err := strconv.ParseUint(arg, 10, 32)
			if err != nil {
				writeJSON(w, http.StatusBadRequest, map[string]any{"error": "Invalid height parameter"})
				return
			}
			in, ok := s.Tracker.ByHeight(uint32(height))
			s.header(w, in, ok, bin)
		}))
		mux.HandleFunc("GET "+p+"/header/hash/{hash}", s.ready(func(w http.ResponseWriter, r *http.Request) {
			arg, bin := strings.CutSuffix(r.PathValue("hash"), ".bin")
			hash, err := chain.ParseHash(arg)
			if err != nil {
				writeJSON(w, http.StatusBadRequest, map[string]any{"error": "Invalid hash parameter"})
				return
			}
			in, ok := s.Tracker.ByHash(hash)
			s.header(w, in, ok, bin)
		}))
		for _, route := range []string{"/headers", "/headers.bin"} {
			mux.HandleFunc("GET "+p+route, s.ready(func(w http.ResponseWriter, r *http.Request) {
				height, count, ok := parseRange(r)
				if !ok {
					writeJSON(w, http.StatusBadRequest, map[string]any{"error": "missing or invalid parameter: height or count"})
					return
				}
				data := s.Tracker.Headers(height, count)
				if data == nil && s.unsure(w) {
					return
				}
				w.Header().Set("Content-Type", "application/octet-stream")
				_, _ = w.Write(data)
			}))
		}
	}

	// Legacy chaintracks: every answer is {"status", "value"}.
	mux.HandleFunc("GET /getChain", func(w http.ResponseWriter, _ *http.Request) {
		legacy(w, s.Tracker.Params().Name)
	})
	// What a chaintracks service says of itself. This tracker keeps one
	// store, so the bulk height and the live height are both the tip's.
	mux.HandleFunc("GET /getInfo", s.ready(func(w http.ResponseWriter, _ *http.Request) {
		st := s.Tracker.Stats()
		live := make([]string, 0, len(st.Sources))
		for name := range st.Sources {
			live = append(live, name)
		}
		sort.Strings(live)
		legacy(w, map[string]any{
			"chain": s.Tracker.Params().Name, "heightBulk": st.Tip.Height, "heightLive": st.Tip.Height,
			"storage": "bheaderd", "bulkIngestors": []string{}, "liveIngestors": live, "packages": []any{},
		})
	}))
	mux.HandleFunc("GET /getPresentHeight", s.ready(func(w http.ResponseWriter, _ *http.Request) {
		legacy(w, s.Tracker.Tip().Height)
	}))
	mux.HandleFunc("GET /findChainTipHashHex", s.ready(func(w http.ResponseWriter, _ *http.Request) {
		legacy(w, s.Tracker.Tip().Hash.String())
	}))
	mux.HandleFunc("GET /findChainTipHeaderHex", s.ready(func(w http.ResponseWriter, _ *http.Request) {
		legacy(w, blockHeader(s.Tracker.Tip()))
	}))
	mux.HandleFunc("GET /findHeaderHexForHeight", s.ready(func(w http.ResponseWriter, r *http.Request) {
		height, err := strconv.ParseUint(r.URL.Query().Get("height"), 10, 32)
		if err != nil {
			legacyError(w, http.StatusBadRequest, "ERR_INVALID_PARAMS", "Missing or invalid height parameter")
			return
		}
		in, ok := s.Tracker.ByHeight(uint32(height))
		if !ok {
			if s.unsure(w) {
				return
			}
			legacyError(w, http.StatusNotFound, "ERR_NOT_FOUND", "Header not found at height "+strconv.FormatUint(height, 10))
			return
		}
		legacy(w, blockHeader(in))
	}))
	mux.HandleFunc("GET /findHeaderHexForBlockHash", s.ready(func(w http.ResponseWriter, r *http.Request) {
		hash, err := chain.ParseHash(r.URL.Query().Get("hash"))
		if err != nil {
			legacyError(w, http.StatusBadRequest, "ERR_INVALID_PARAMS", "Missing or invalid hash parameter")
			return
		}
		in, ok := s.Tracker.ByHash(hash)
		if !ok {
			if s.unsure(w) {
				return
			}
			legacyError(w, http.StatusNotFound, "ERR_NOT_FOUND", "Header not found for hash "+hash.String())
			return
		}
		legacy(w, blockHeader(in))
	}))
	mux.HandleFunc("GET /getHeaders", s.ready(func(w http.ResponseWriter, r *http.Request) {
		height, count, ok := parseRange(r)
		if !ok {
			legacyError(w, http.StatusBadRequest, "ERR_INVALID_PARAMS", "missing or invalid parameter: height or count")
			return
		}
		data := s.Tracker.Headers(height, count)
		if data == nil && s.unsure(w) {
			return
		}
		legacy(w, hex.EncodeToString(data))
	}))

	// For an operator.
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		st := s.Tracker.Stats()
		writeJSON(w, http.StatusOK, map[string]any{"network": st.Network, "ready": st.Ready, "height": st.Tip.Height, "version": s.Version, "storage_failed": st.Failed})
	})
	mux.HandleFunc("GET /readyz", s.ready(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("ok\n"))
	}))
	mux.HandleFunc("GET /metrics", s.metrics)

	if s.CORS == "" {
		return mux
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", s.CORS)
		if r.Method == http.MethodOptions {
			w.Header().Set("Access-Control-Allow-Methods", "GET, OPTIONS")
			w.Header().Set("Access-Control-Allow-Headers", "*")
			w.WriteHeader(http.StatusNoContent)
			return
		}
		mux.ServeHTTP(w, r)
	})
}

// ready answers 503 while the tracker cannot say what the chain is, which
// is not the same as "not found".
func (s *Server) ready(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if s.unsure(w) {
			return
		}
		next(w, r)
	}
}

// unsure answers 503 and reports true when the tracker is not ready. A
// route calls it again before it answers "not found": storage can fail
// between the first check and the read, and a header that could not be read
// is not a header the chain does not have.
func (s *Server) unsure(w http.ResponseWriter) bool {
	st := s.Tracker.Stats()
	if st.Ready {
		return false
	}
	reason := "the chain has not reached this release's last checkpoint yet"
	if st.Failed {
		reason = "storage failed; the process is to be started again"
	}
	w.Header().Set("Retry-After", "5")
	writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": reason, "height": st.Tip.Height})
	return true
}

func (s *Server) header(w http.ResponseWriter, in tracker.Info, ok, bin bool) {
	switch {
	case !ok && s.unsure(w):
	case !ok:
		writeJSON(w, http.StatusNotFound, map[string]any{"error": "Header not found"})
	case bin:
		writeBinary(w, in)
	default:
		writeJSON(w, http.StatusOK, blockHeader(in))
	}
}

// stream sends events as server-sent events until the caller leaves. With
// first set it starts with the current tip. render returns nil for an
// event the stream does not carry.
func (s *Server) stream(w http.ResponseWriter, r *http.Request, first bool, render func(tracker.Event) any) {
	limit := int64(s.MaxStreams)
	if limit == 0 {
		limit = DefaultMaxStreams
	}
	if s.streams.Add(1) > limit {
		s.streams.Add(-1)
		w.Header().Set("Retry-After", "5")
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "as many event streams are open as are served"})
		return
	}
	defer s.streams.Add(-1)
	rc := http.NewResponseController(w)
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	events, stop := s.Tracker.Subscribe()
	defer stop()
	write := func(text string) bool {
		_ = rc.SetWriteDeadline(time.Now().Add(streamWrite))
		if _, err := fmt.Fprint(w, text); err != nil {
			return false
		}
		return rc.Flush() == nil
	}
	send := func(v any) bool {
		b, err := json.Marshal(v)
		if err != nil {
			return false
		}
		return write("data: " + string(b) + "\n\n")
	}
	if first && s.Tracker.Ready() {
		if !send(render(tracker.Event{Tip: s.Tracker.Tip()})) {
			return
		}
	} else if rc.Flush() != nil {
		return
	}
	tick := time.NewTicker(keepalive)
	defer tick.Stop()
	for {
		select {
		case <-r.Context().Done():
			return
		case ev, ok := <-events:
			if !ok {
				return
			}
			if !s.Tracker.Ready() {
				continue
			}
			if v := render(ev); v != nil && !send(v) {
				return
			}
		case <-tick.C:
			if !write(": keepalive\n\n") {
				return
			}
		}
	}
}

func (s *Server) status() map[string]any {
	st := s.Tracker.Stats()
	out := map[string]any{
		"network": st.Network, "ready": st.Ready, "height": st.Tip.Height, "hash": st.Tip.Hash.String(),
		"work": fmt.Sprintf("%064x", st.Work), "reorgs": st.Reorgs, "branch_headers": st.Branch,
	}
	out["storage_failed"] = st.Failed
	if c := s.Tracker.Params().Last(); c != nil {
		out["checkpoint"] = map[string]any{"height": c.Height, "hash": c.Hash.String()}
		out["checkpoints"] = len(s.Tracker.Params().Checkpoints)
		out["checkpoints_passed"] = st.Passed
	}
	srcs := map[string]any{}
	for name, src := range st.Sources {
		m := map[string]any{
			"offered": src.Offered, "extended": src.Extended, "branched": src.Branched, "known": src.Known,
			"refused": src.Refused, "claimed_height": src.Claimed,
		}
		if src.Claimed != 0 {
			m["lag"] = int64(src.Claimed) - int64(st.Tip.Height)
		}
		if src.Err != "" {
			m["error"] = src.Err
		}
		if !src.Last.IsZero() {
			m["last"] = src.Last.UTC().Format(time.RFC3339)
		}
		srcs[name] = m
	}
	out["sources"] = srcs
	return out
}

// metrics writes the Prometheus text format by hand: the daemon imports
// nothing but the standard library.
func (s *Server) metrics(w http.ResponseWriter, _ *http.Request) {
	st := s.Tracker.Stats()
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	var b strings.Builder
	gauge := func(name, help string, v any) {
		fmt.Fprintf(&b, "# HELP %s %s\n# TYPE %s gauge\n%s %v\n", name, help, name, name, v)
	}
	ready := 0
	if st.Ready {
		ready = 1
	}
	gauge("bheader_ready", "1 when the chain has passed the last checkpoint and answers.", ready)
	failed := 0
	if st.Failed {
		failed = 1
	}
	gauge("bheader_storage_failed", "1 when storage failed: nothing is taken or answered until a restart.", failed)
	gauge("bheader_tip_height", "Height of the best chain's tip.", st.Tip.Height)
	gauge("bheader_tip_time_seconds", "Time in the best chain's tip header.", st.Tip.Header.Time())
	gauge("bheader_branch_headers", "Headers kept on branches with less work.", st.Branch)
	fmt.Fprintf(&b, "# HELP bheader_reorgs_total Changes of the best chain that removed headers.\n# TYPE bheader_reorgs_total counter\nbheader_reorgs_total %d\n", st.Reorgs)
	names := make([]string, 0, len(st.Sources))
	for name := range st.Sources {
		names = append(names, name)
	}
	sort.Strings(names)
	b.WriteString("# HELP bheader_source_headers_total Headers a source offered, by what became of them.\n# TYPE bheader_source_headers_total counter\n")
	for _, name := range names {
		src := st.Sources[name]
		for _, r := range []struct {
			result string
			n      uint64
		}{{"extended", src.Extended}, {"branched", src.Branched}, {"known", src.Known}} {
			fmt.Fprintf(&b, "bheader_source_headers_total{source=%q,result=%q} %d\n", name, r.result, r.n)
		}
		for _, reason := range tracker.Reasons() {
			fmt.Fprintf(&b, "bheader_source_headers_total{source=%q,result=%q} %d\n", name, "refused_"+reason, src.Refused[reason])
		}
	}
	b.WriteString("# HELP bheader_source_claimed_height Tip height a source last said it has.\n# TYPE bheader_source_claimed_height gauge\n")
	for _, name := range names {
		fmt.Fprintf(&b, "bheader_source_claimed_height{source=%q} %d\n", name, st.Sources[name].Claimed)
	}
	b.WriteString("# HELP bheader_source_up 1 when a source last worked.\n# TYPE bheader_source_up gauge\n")
	for _, name := range names {
		up := 1
		if st.Sources[name].Err != "" {
			up = 0
		}
		fmt.Fprintf(&b, "bheader_source_up{source=%q} %d\n", name, up)
	}
	_, _ = w.Write([]byte(b.String()))
}

// native is a header in the /v1 shape.
func native(in tracker.Info) map[string]any {
	return map[string]any{
		"hash": in.Hash.String(), "height": in.Height, "known": true,
		"merkleRoot": in.Header.Root().String(), "header": hex.EncodeToString(in.Header[:]),
	}
}

// blockHeader is a header in the chaintracks shape. Hashes are display
// hex: a caller compares merkleRoot as a string.
func blockHeader(in tracker.Info) map[string]any {
	h := in.Header
	return map[string]any{
		"version": h.Version(), "previousHash": h.Prev().String(), "merkleRoot": h.Root().String(),
		"time": h.Time(), "bits": h.Bits(), "nonce": h.Nonce(), "height": in.Height, "hash": in.Hash.String(),
	}
}

func hashes(hs []chain.Hash) []string {
	out := make([]string, len(hs))
	for i, h := range hs {
		out[i] = h.String()
	}
	return out
}

func parseHeight(w http.ResponseWriter, raw string) (uint32, bool) {
	v, err := strconv.ParseUint(raw, 10, 32)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "height"})
		return 0, false
	}
	return uint32(v), true
}

func parseRange(r *http.Request) (height, count uint32, ok bool) {
	h, err1 := strconv.ParseUint(r.URL.Query().Get("height"), 10, 32)
	c, err2 := strconv.ParseUint(r.URL.Query().Get("count"), 10, 32)
	if err1 != nil || err2 != nil {
		return 0, 0, false
	}
	if c > MaxHeaders {
		c = MaxHeaders
	}
	return uint32(h), uint32(c), true
}

func writeBinary(w http.ResponseWriter, in tracker.Info) {
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("X-Block-Height", strconv.FormatUint(uint64(in.Height), 10))
	_, _ = w.Write(in.Header[:])
}

func legacy(w http.ResponseWriter, value any) {
	writeJSON(w, http.StatusOK, map[string]any{"status": "success", "value": value})
}

func legacyError(w http.ResponseWriter, code int, name, description string) {
	writeJSON(w, code, map[string]any{"status": "error", "code": name, "description": description})
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
