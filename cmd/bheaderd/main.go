// Command bheaderd keeps a network's block headers and answers what the
// root is at a height and what the tip is, for anything on the machine: an
// overlay host, a wallet, a command. It does nothing else.
//
//	bheaderd -network main -dir /var/lib/bheader \
//	    -source bulk=https://example.net/blockheaders \
//	    -source chaintracks=https://example.net/chaintracks/v2 \
//	    -source woc=https://api.whatsonchain.com/v1/bsv/main \
//	    -source teranode=http://teranode.example.net:8090/api/v1 \
//	    -source p2p=node.example.net:8333
//
// It takes headers from the sources it is given, checks every one itself
// (work, the difficulty rule, the release's checkpoint), keeps the chain
// with the most work, and serves it on loopback. It holds no key, has no
// accounts and writes no request log.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/lightwebinc/bheader/api"
	"github.com/lightwebinc/bheader/chain"
	"github.com/lightwebinc/bheader/source"
	"github.com/lightwebinc/bheader/tracker"
)

// version is stamped at build time (-X main.version=...). A binary made by
// "go install module@version" has no stamp and says the module's version.
var version = "dev"

func init() {
	if version != "dev" {
		return
	}
	if bi, ok := debug.ReadBuildInfo(); ok && bi.Main.Version != "" && bi.Main.Version != "(devel)" {
		version = strings.TrimPrefix(bi.Main.Version, "v")
	}
}

type sources []string

func (s *sources) String() string     { return strings.Join(*s, ",") }
func (s *sources) Set(v string) error { *s = append(*s, v); return nil }

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:], os.Stdout, os.Stderr, nil); err != nil {
		fmt.Fprintln(os.Stderr, "bheaderd:", err)
		os.Exit(1)
	}
}

// run is the command. listening, when not nil, is told the address the
// HTTP listener took (for a test that asks for port 0).
func run(ctx context.Context, args []string, stdout, stderr io.Writer, listening func(net.Addr)) error {
	fs := flag.NewFlagSet("bheaderd", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var srcs sources
	network := fs.String("network", "main", "the network: main, test, or the path of a private chain's profile (JSON)")
	dir := fs.String("dir", "", "where the headers are kept; empty keeps them in memory only")
	listen := fs.String("listen", "127.0.0.1:8090", "the address to serve on; empty serves no TCP address")
	socket := fs.String("socket", "", "a Unix socket to serve on as well")
	cors := fs.String("cors", "", "send this Access-Control-Allow-Origin (usually *), for a wallet in a browser")
	showVersion := fs.Bool("version", false, "print the version and exit")
	fs.Var(&srcs, "source", "a source of headers, kind=URL; repeat for more. Kinds: bulk (a folder of header files), chaintracks (the chaintracks v2 routes: another bheaderd is one), woc (the WhatsOnChain API for one network), teranode (a Teranode node's asset service, .../api/v1), lane (lane=127.0.0.1:PORT: a loopback listener the delivery edge's header lane dials, new headers only; pair it with a source that catches up), p2p (p2p=HOST[:PORT]: a node, over the node protocol; one source per peer). Any one source can move the tip to a chain with more work: give several independent ones")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if *showVersion {
		_, _ = fmt.Fprintln(stdout, version)
		return nil
	}
	if fs.NArg() != 0 {
		return fmt.Errorf("unexpected argument %q", fs.Arg(0))
	}
	params, err := profile(*network)
	if err != nil {
		return err
	}
	bulk, follow, err := parseSources(srcs, params)
	if err != nil {
		return err
	}
	if *listen == "" && *socket == "" {
		return errors.New("nothing to serve on: give -listen or -socket")
	}

	logger := slog.New(slog.NewTextHandler(stderr, nil))
	t, err := tracker.New(tracker.Options{Params: params, Dir: *dir, Log: logger})
	if err != nil {
		return err
	}
	defer func() { _ = t.Close() }()
	ctx, stopSources := context.WithCancel(ctx)
	defer stopSources()

	// What this process trusts, said once, where an operator will see it.
	trust := []any{"network", params.Name, "version", version, "height", t.Tip().Height}
	if c := params.Last(); c != nil {
		trust = append(trust, "checkpoint_height", c.Height, "checkpoint_hash", c.Hash.String(), "checkpoints", len(params.Checkpoints))
	}
	if params.MinWork != nil {
		trust = append(trust, "minimum_work", fmt.Sprintf("%x", params.MinWork))
	}
	logger.Info("bheaderd trusts its release's checkpoint and minimum work, and that the chain with the most work among its sources is the chain", trust...)
	if *dir == "" {
		logger.Warn("no -dir: headers are kept in memory and fetched again at the next start")
	}
	if len(srcs) == 0 {
		logger.Warn("no -source: this process serves what it holds and learns nothing new")
	}

	handler := (&api.Server{Tracker: t, CORS: *cors, Version: version}).Handler()
	var listeners []net.Listener
	if *listen != "" {
		ln, err := net.Listen("tcp", *listen)
		if err != nil {
			return err
		}
		listeners = append(listeners, ln)
		if listening != nil {
			listening(ln.Addr())
		}
	}
	if *socket != "" {
		if err := clearSocket(*socket); err != nil {
			return err
		}
		// Who may ask is the socket's owner and group, whatever the
		// process's mask says, from the moment the socket exists.
		mask := syscall.Umask(0o117)
		ln, err := net.Listen("unix", *socket)
		syscall.Umask(mask)
		if err != nil {
			return err
		}
		if err := os.Chmod(*socket, 0o660); err != nil {
			_ = ln.Close()
			return err
		}
		listeners = append(listeners, ln)
	}
	var wg sync.WaitGroup
	servers := make([]*http.Server, 0, len(listeners))
	for _, ln := range listeners {
		// The longest answer is 800 kB: a caller that does not finish
		// its request's headers, does not read its answer or sits idle
		// is let go. No route reads a body. An event stream sets its
		// own deadline at every write.
		srv := &http.Server{
			Handler:           handler,
			ReadHeaderTimeout: 10 * time.Second,
			WriteTimeout:      60 * time.Second,
			IdleTimeout:       2 * time.Minute,
			MaxHeaderBytes:    16 << 10,
		}
		servers = append(servers, srv)
		logger.Info("serving", "address", ln.Addr().String())
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
				logger.Error("serving failed", "address", ln.Addr().String(), "err", err)
			}
		}()
	}

	// Bulk sources one after another, so a tracker with nothing catches up
	// from files. The services are followed from the start beside them: a
	// bulk source that is slow or down holds nothing back.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for _, b := range bulk {
			if err := b.Run(ctx, t); err != nil && ctx.Err() == nil {
				logger.Warn("a bulk source failed", "source", b.Name(), "err", err)
			}
		}
		if len(bulk) > 0 && ctx.Err() == nil {
			logger.Info("bulk sources read", "height", t.Tip().Height, "ready", t.Ready())
		}
	}()
	for _, f := range follow {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := f.Run(ctx, t); err != nil && ctx.Err() == nil {
				logger.Error("source stopped", "source", f.Name(), "err", err)
			}
		}()
	}

	var failed error
	select {
	case <-ctx.Done():
	case <-t.Failed():
		// Leave, so whoever runs this starts it again: a start reads and
		// checks what is on disk.
		failed = tracker.ErrStorage
		stopSources()
	}
	shut, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for _, srv := range servers {
		_ = srv.Shutdown(shut)
		_ = srv.Close() // event streams do not end on their own
	}
	wg.Wait()
	if *socket != "" {
		_ = os.Remove(*socket)
	}
	return failed
}

// clearSocket removes what a stopped process left at path. It removes
// nothing else: not a file that is not a socket, and not a socket a running
// process answers on.
func clearSocket(path string) error {
	fi, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if fi.Mode()&os.ModeSocket == 0 {
		return fmt.Errorf("-socket %s: it exists and is not a socket", path)
	}
	c, err := net.DialTimeout("unix", path, time.Second)
	if err == nil {
		_ = c.Close()
		return fmt.Errorf("-socket %s: another process is serving on it", path)
	}
	// Only a socket that refuses is one nobody listens on. One that does
	// not answer in time may belong to a process that is busy.
	if !errors.Is(err, syscall.ECONNREFUSED) {
		return fmt.Errorf("-socket %s: it cannot be told whether a process is serving on it: %w", path, err)
	}
	return os.Remove(path)
}

func profile(network string) (*chain.Params, error) {
	switch network {
	case "main":
		return chain.Mainnet(), nil
	case "test":
		return chain.Testnet(), nil
	}
	data, err := os.ReadFile(network) //nolint:gosec // the operator's file
	if err != nil {
		return nil, fmt.Errorf("-network is main, test, or a profile's path: %w", err)
	}
	return chain.Custom(data)
}

func parseSources(srcs []string, params *chain.Params) (bulk, follow []source.Source, err error) {
	seen := map[string]int{}
	for _, s := range srcs {
		kind, url, ok := strings.Cut(s, "=")
		switch {
		case ok && kind == "lane":
			// Not a URL: the loopback address the edge's header lane dials.
			if err := source.CheckLoopback(url); err != nil {
				return nil, nil, fmt.Errorf("-source %q: %w", s, err)
			}
		case ok && kind == "p2p":
			// Not a URL: a node's host and port.
			if url, err = peerAddr(url, params); err != nil {
				return nil, nil, fmt.Errorf("-source %q: %w", s, err)
			}
		case !ok || (!strings.HasPrefix(url, "http://") && !strings.HasPrefix(url, "https://")):
			return nil, nil, fmt.Errorf("-source %q: want kind=URL with an http or https URL, lane=ADDR or p2p=HOST[:PORT]", s)
		}
		seen[kind]++
		label := kind
		if seen[kind] > 1 {
			label = fmt.Sprintf("%s-%d", kind, seen[kind])
		}
		switch kind {
		case "bulk":
			bulk = append(bulk, &source.Bulk{Label: label, Base: url})
		case "chaintracks":
			follow = append(follow, &source.Chaintracks{Label: label, Base: url})
		case "woc":
			follow = append(follow, &source.WhatsOnChain{Label: label, Base: url})
		case "teranode":
			follow = append(follow, &source.Teranode{Label: label, Base: url})
		case "lane":
			follow = append(follow, &source.Lane{Label: label, Addr: url})
		case "p2p":
			follow = append(follow, &source.P2P{Label: label, Addr: url, Magic: params.Magic, Version: version})
		default:
			return nil, nil, fmt.Errorf("-source %q: the kinds are bulk, chaintracks, woc, teranode, lane and p2p", s)
		}
	}
	return bulk, follow, nil
}

// peerAddr is a p2p source's host:port, the profile's port when none is
// given. The network must say its magic: without it no message can be
// framed.
func peerAddr(addr string, params *chain.Params) (string, error) {
	if params.Magic == ([4]byte{}) {
		return "", fmt.Errorf("the profile of %q says no magic: add \"magic\" (and \"port\")", params.Name)
	}
	if addr == "" || strings.Contains(addr, "/") {
		return "", errors.New("want a node's HOST or HOST:PORT")
	}
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		// No port: the bare host, an IPv6 address in brackets included.
		if params.Port == 0 {
			return "", fmt.Errorf("no port, and the profile of %q says none", params.Name)
		}
		host, port = strings.Trim(addr, "[]"), strconv.Itoa(int(params.Port))
	}
	if n, err := strconv.ParseUint(port, 10, 16); err != nil || n == 0 {
		return "", fmt.Errorf("port %q", port)
	}
	if host == "" {
		return "", errors.New("want a node's HOST or HOST:PORT")
	}
	return net.JoinHostPort(host, port), nil
}
