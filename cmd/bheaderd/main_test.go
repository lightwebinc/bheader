package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lightwebinc/bheader/api"
	"github.com/lightwebinc/bheader/internal/testchain"
)

// start runs the command and returns its base URL and what stops it.
func start(t *testing.T, args ...string) (string, func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	addr := make(chan net.Addr, 1)
	done := make(chan error, 1)
	var stderr bytes.Buffer
	go func() {
		done <- run(ctx, append([]string{"-listen", "127.0.0.1:0"}, args...), io.Discard, &stderr, func(a net.Addr) { addr <- a })
	}()
	select {
	case a := <-addr:
		return "http://" + a.String(), func() {
			cancel()
			select {
			case err := <-done:
				if err != nil {
					t.Fatalf("run: %v\n%s", err, stderr.String())
				}
			case <-time.After(10 * time.Second):
				t.Fatal("the command did not stop")
			}
		}
	case err := <-done:
		cancel()
		t.Fatalf("run: %v\n%s", err, stderr.String())
	case <-time.After(10 * time.Second):
		cancel()
		t.Fatal("the command did not listen")
	}
	return "", nil
}

func height(t *testing.T, base string) float64 {
	t.Helper()
	resp, err := http.Get(base + "/v1/tip") //nolint:noctx,gosec // a test server
	if err != nil {
		return -1
	}
	defer func() { _ = resp.Body.Close() }()
	var v map[string]any
	if resp.StatusCode != 200 || json.NewDecoder(resp.Body).Decode(&v) != nil {
		return -1
	}
	return v["height"].(float64)
}

// TestDaemon: a private chain's profile, a service to follow, headers kept
// on disk; a second start answers from disk with no source at all; and a
// socket serves the same routes.
func TestDaemon(t *testing.T) {
	p := testchain.Params(t)
	up := testchain.Open(t, p)
	hs := testchain.Grow(t, up, p.Genesis, 0, 30, 1)
	upstream := httptest.NewServer((&api.Server{Tracker: up}).Handler())
	defer upstream.Close()

	home := t.TempDir()
	prof := filepath.Join(home, "lab.json")
	if err := os.WriteFile(prof, []byte(`{"name":"lab","genesis":"`+hex.EncodeToString(p.Genesis[:])+`"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	data := filepath.Join(home, "data")
	base, stop := start(t, "-network", prof, "-dir", data, "-source", "chaintracks="+upstream.URL+"/chaintracks/v2")
	deadline := time.Now().Add(10 * time.Second)
	for height(t, base) != 30 {
		if time.Now().After(deadline) {
			t.Fatalf("height %v, want 30", height(t, base))
		}
		time.Sleep(20 * time.Millisecond)
	}
	stop()
	if st, err := os.Stat(filepath.Join(data, "lab.headers")); err != nil || st.Size() != 31*80 {
		t.Fatalf("the file: %v", err)
	}

	sock := filepath.Join(home, "h.sock")
	base, stop = start(t, "-network", prof, "-dir", data, "-socket", sock)
	defer stop()
	if height(t, base) != 30 {
		t.Fatal("a restart with no source does not answer from disk")
	}
	client := &http.Client{Transport: &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", sock)
	}}}
	if fi, err := os.Stat(sock); err != nil || fi.Mode().Perm() != 0o660 {
		t.Fatalf("the socket's mode: %v, %v", fi, err)
	}
	resp, err := client.Get("http://bheaderd/v1/root/7") //nolint:noctx // a test socket
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, _ := io.ReadAll(resp.Body)
	if !strings.Contains(string(body), hs[6].Root().String()) {
		t.Fatalf("over the socket: %s", body)
	}
}

func TestArguments(t *testing.T) {
	for _, args := range [][]string{
		{"-source", "bulk"},
		{"-source", "p2p=http://x"},
		{"-source", "bulk=ftp://x"},
		{"-network", "/nonexistent/profile.json"},
		{"-listen", "", "-network", "main"},
		{"extra"},
	} {
		if err := run(context.Background(), args, io.Discard, io.Discard, nil); err == nil {
			t.Fatalf("%v: accepted", args)
		}
	}
	var out bytes.Buffer
	if err := run(context.Background(), []string{"-version"}, &out, io.Discard, nil); err != nil || out.String() != "dev\n" {
		t.Fatalf("version: %v %q", err, out.String())
	}
}

// TestSourceKinds: every kind is taken, a second of one kind is numbered,
// and the bulk sources are kept apart from the followed ones.
func TestSourceKinds(t *testing.T) {
	bulk, follow, err := parseSources([]string{
		"bulk=https://bulk.example.net/blockheaders",
		"chaintracks=https://a.example.net/chaintracks/v2",
		"chaintracks=https://b.example.net/v2",
		"woc=https://woc.example.net/v1/bsv/main",
		"lane=127.0.0.1:8091",
	})
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, s := range append(bulk, follow...) {
		names = append(names, s.Name())
	}
	if len(bulk) != 1 || strings.Join(names, " ") != "bulk chaintracks chaintracks-2 woc lane" {
		t.Fatalf("bulk %d, names %v", len(bulk), names)
	}
}

// TestLaneSourceLoopback: a lane listens on loopback only.
func TestLaneSourceLoopback(t *testing.T) {
	for _, s := range []string{"lane=0.0.0.0:8091", "lane=http://127.0.0.1:8091"} {
		if _, _, err := parseSources([]string{s}); err == nil {
			t.Errorf("%s accepted", s)
		}
	}
}

// TestClearSocket: only a socket nobody answers on is removed.
func TestClearSocket(t *testing.T) {
	dir := t.TempDir()
	if err := clearSocket(filepath.Join(dir, "none")); err != nil {
		t.Fatalf("no file: %v", err)
	}
	file := filepath.Join(dir, "file")
	if err := os.WriteFile(file, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := clearSocket(file); err == nil {
		t.Fatal("a file that is not a socket was accepted")
	}
	if _, err := os.Stat(file); err != nil {
		t.Fatal("a file that is not a socket was removed")
	}
	live := filepath.Join(dir, "live.sock")
	ln, err := net.Listen("unix", live)
	if err != nil {
		t.Fatal(err)
	}
	if err := clearSocket(live); err == nil {
		t.Fatal("a socket in use was accepted")
	}
	ln.(*net.UnixListener).SetUnlinkOnClose(false)
	_ = ln.Close()
	if err := clearSocket(live); err != nil {
		t.Fatalf("a socket a stopped process left: %v", err)
	}
	if _, err := os.Stat(live); !os.IsNotExist(err) {
		t.Fatal("the stale socket is still there")
	}
}
