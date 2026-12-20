package source

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lightwebinc/bheader/chain"
	"github.com/lightwebinc/bheader/internal/testchain"
	"github.com/lightwebinc/bheader/tracker"
)

var testMagic = [4]byte{0xda, 0xb5, 0xbf, 0xfa}

// stubPeer is a node as a header follower sees one: it answers version with
// version and verack, getheaders with the headers after the first locator
// hash it holds (at most max), ping with pong, and announces what it is
// told to.
type stubPeer struct {
	t  *testing.T
	ln net.Listener

	mu       sync.Mutex
	chain    []chain.Header // from genesis
	max      int
	asked    int
	pongs    int
	sendhdrs bool
	conns    int
	cur      net.Conn
	// answer, when set, replaces the answer to getheaders.
	answer func(loc []chain.Hash) []byte
}

func newStubPeer(t *testing.T, hs []chain.Header) *stubPeer {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &stubPeer{t: t, ln: ln, chain: hs, max: p2pMaxHeaders}
	t.Cleanup(func() { _ = ln.Close() })
	go p.accept()
	return p
}

func (p *stubPeer) addr() string { return p.ln.Addr().String() }

func (p *stubPeer) accept() {
	for {
		c, err := p.ln.Accept()
		if err != nil {
			return
		}
		p.mu.Lock()
		p.conns++
		p.cur = c
		p.mu.Unlock()
		go p.serve(c)
	}
}

func (p *stubPeer) write(c net.Conn, cmd string, payload []byte) {
	_, _ = c.Write(encodeMsg(testMagic, cmd, payload))
}

func (p *stubPeer) set(hs []chain.Header) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.chain = hs
}

// send writes a message on the open connection.
func (p *stubPeer) send(cmd string, payload []byte) {
	p.mu.Lock()
	c := p.cur
	p.mu.Unlock()
	p.write(c, cmd, payload)
}

func (p *stubPeer) stat() (asked, pongs, conns int, sendhdrs bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.asked, p.pongs, p.conns, p.sendhdrs
}

func headersMsg(hs []chain.Header) []byte {
	var b bytes.Buffer
	writeVarInt(&b, uint64(len(hs)))
	for _, h := range hs {
		b.Write(h[:])
		b.WriteByte(0)
	}
	return b.Bytes()
}

func peerVersion(height int32) []byte {
	var b bytes.Buffer
	_ = binary.Write(&b, binary.LittleEndian, int32(70016))
	b.Write(make([]byte, 8+8+26+26+8))
	ua := "/stub:1/"
	writeVarInt(&b, uint64(len(ua)))
	b.WriteString(ua)
	_ = binary.Write(&b, binary.LittleEndian, height)
	b.WriteByte(1)
	return b.Bytes()
}

func (p *stubPeer) serve(c net.Conn) {
	defer func() { _ = c.Close() }()
	for {
		m, err := readMsg(c, testMagic)
		if err != nil {
			return
		}
		switch m.cmd {
		case "version":
			p.mu.Lock()
			h := int32(len(p.chain) - 1) //nolint:gosec // small
			p.mu.Unlock()
			p.write(c, "version", peerVersion(h))
			p.write(c, "verack", nil)
		case "ping":
			p.mu.Lock()
			p.pongs++
			p.mu.Unlock()
			p.write(c, "pong", m.payload)
		case "sendheaders":
			p.mu.Lock()
			p.sendhdrs = true
			p.mu.Unlock()
		case "getheaders":
			r := bytes.NewReader(m.payload[4:])
			n, _ := readVarInt(r)
			loc := make([]chain.Hash, n)
			for i := range loc {
				_, _ = io.ReadFull(r, loc[i][:])
			}
			p.mu.Lock()
			p.asked++
			answer := p.answer
			var out []chain.Header
			if answer == nil {
				from := -1
				for _, h := range loc {
					for i, ch := range p.chain {
						if ch.Hash() == h {
							from = i
							break
						}
					}
					if from >= 0 {
						break
					}
				}
				for i := from + 1; i < len(p.chain) && len(out) < p.max; i++ {
					out = append(out, p.chain[i])
				}
			}
			p.mu.Unlock()
			if answer != nil {
				p.write(c, "headers", answer(loc))
			} else {
				p.write(c, "headers", headersMsg(out))
			}
		}
	}
}

func runP2P(t *testing.T, tr *tracker.Tracker, addr string) (*P2P, context.CancelFunc) {
	t.Helper()
	src := &P2P{Addr: addr, Magic: testMagic, Poll: time.Hour, MinWait: 20 * time.Millisecond, MaxWait: 50 * time.Millisecond, Version: "test"}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { _ = src.Run(ctx, tr); close(done) }()
	t.Cleanup(func() { cancel(); <-done })
	return src, cancel
}

// TestP2PCatchesUpAndFollows: a tracker with nothing reads the peer's chain
// in full answers of 2,000, then takes a new tip announced as headers and
// one announced by inv.
func TestP2PCatchesUpAndFollows(t *testing.T) {
	p := testchain.Params(t)
	up := testchain.Open(t, p)
	hs := append([]chain.Header{p.Genesis}, testchain.Grow(t, up, p.Genesis, 0, 4500, 1)...)
	peer := newStubPeer(t, hs)
	tr := testchain.Open(t, p)
	runP2P(t, tr, peer.addr())

	until(t, "catch up", func() bool { return tr.Tip().Hash == hs[4500].Hash() })
	until(t, "the claimed height", func() bool { return tr.Stats().Sources["p2p"].Claimed == 4500 })
	if asked, _, _, sendhdrs := peer.stat(); asked < 3 || !sendhdrs {
		t.Fatalf("asked %d, sendheaders %v", asked, sendhdrs)
	}

	next := testchain.Grow(t, up, hs[4500], 4500, 2, 1)
	peer.send("headers", headersMsg(next[:1]))
	until(t, "the announced tip", func() bool { return tr.Tip().Hash == next[0].Hash() })

	hs = append(hs, next...)
	peer.set(hs)
	var inv bytes.Buffer
	writeVarInt(&inv, 1)
	_ = binary.Write(&inv, binary.LittleEndian, uint32(p2pMsgBlock))
	h := next[1].Hash()
	inv.Write(h[:])
	peer.send("inv", inv.Bytes())
	until(t, "the tip announced by inv", func() bool { return tr.Tip().Hash == next[1].Hash() })
	if st := tr.Stats().Sources["p2p"]; st.Err != "" || st.Claimed != 4502 {
		t.Fatalf("source %+v", st)
	}
	if _, _, conns, _ := peer.stat(); conns != 1 {
		t.Fatalf("%d connections, want 1", conns)
	}
}

// TestP2PAnnouncedOrphanAsks: a tip announced whose parent is not held is
// asked for from the tracker's chain.
func TestP2PAnnouncedOrphanAsks(t *testing.T) {
	p := testchain.Params(t)
	up := testchain.Open(t, p)
	hs := append([]chain.Header{p.Genesis}, testchain.Grow(t, up, p.Genesis, 0, 10, 1)...)
	peer := newStubPeer(t, hs)
	tr := testchain.Open(t, p)
	runP2P(t, tr, peer.addr())
	until(t, "catch up", func() bool { return tr.Tip().Hash == hs[10].Hash() })

	more := testchain.Grow(t, up, hs[10], 10, 3, 1)
	peer.set(append(hs, more...))
	peer.send("headers", headersMsg(more[2:]))
	until(t, "the gap filled", func() bool { return tr.Tip().Hash == more[2].Hash() })
	if st := tr.Stats().Sources["p2p"]; st.Err != "" {
		t.Fatalf("source error %q", st.Err)
	}
}

// TestP2PFollowsReorg: a peer whose chain leaves the tracker's below its
// tip and carries more work brings the tracker onto it.
func TestP2PFollowsReorg(t *testing.T) {
	p := testchain.Params(t)
	up := testchain.Open(t, p)
	base := append([]chain.Header{p.Genesis}, testchain.Grow(t, up, p.Genesis, 0, 20, 1)...)
	tr := testchain.Open(t, p)
	if _, _, err := tr.OfferAll(flat(base[1:]), "test"); err != nil {
		t.Fatal(err)
	}
	other := testchain.Open(t, p)
	if _, _, err := other.OfferAll(flat(base[1:]), "test"); err != nil {
		t.Fatal(err)
	}
	fork := testchain.Grow(t, other, base[15], 15, 12, 3)
	peer := newStubPeer(t, append(append([]chain.Header{}, base[:16]...), fork...))
	runP2P(t, tr, peer.addr())
	until(t, "the reorg", func() bool { return tr.Tip().Hash == fork[11].Hash() })
}

func flat(hs []chain.Header) []byte {
	var b []byte
	for _, h := range hs {
		b = append(b, h[:]...)
	}
	return b
}

// TestP2PLimits: an answer of more than 2,000 headers, a message over 1 MiB,
// a message of another network and a header that breaks a rule each close
// the connection, and it is opened again.
func TestP2PLimits(t *testing.T) {
	p := testchain.Params(t)
	up := testchain.Open(t, p)
	hs := append([]chain.Header{p.Genesis}, testchain.Grow(t, up, p.Genesis, 0, 3, 1)...)
	// A header that claims far more work than it carries.
	bad := testchain.Mine(t, hs[3].Hash(), testchain.T0+4*600, testchain.Easy, 9)
	binary.LittleEndian.PutUint32(bad[72:76], 0x1d00ffff)
	withTxs := headersMsg(hs[1:2])
	withTxs[len(withTxs)-1] = 1
	cases := map[string]struct {
		answer func(loc []chain.Hash) []byte
		want   string
	}{
		"2001 headers": {func([]chain.Hash) []byte {
			var b bytes.Buffer
			writeVarInt(&b, p2pMaxHeaders+1)
			b.Write(make([]byte, (p2pMaxHeaders+1)*81))
			return b.Bytes()
		}, "a headers message of 2001 headers"},
		"hostile count": {func([]chain.Hash) []byte { return []byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff} }, "headers message of 18446744073709551615 headers"},
		"over 1 MiB":    {func([]chain.Hash) []byte { return make([]byte, p2pMaxPayload+1) }, "over 1048576"},
		"refused work":  {func([]chain.Hash) []byte { return headersMsg(append(append([]chain.Header{}, hs[1:]...), bad)) }, "a header was refused (work)"},
		"trailing data": {func([]chain.Hash) []byte { return append(headersMsg(hs[1:2]), 0) }, "bytes after its headers"},
		"transactions":  {func([]chain.Hash) []byte { return withTxs }, "transaction count of 1"},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			peer := newStubPeer(t, hs)
			peer.answer = c.answer
			tr := testchain.Open(t, p)
			runP2P(t, tr, peer.addr())
			until(t, "a second connection", func() bool { _, _, conns, _ := peer.stat(); return conns >= 2 })
			until(t, "the error: "+c.want, func() bool { return strings.Contains(tr.Stats().Sources["p2p"].Err, c.want) })
		})
	}
}

// TestP2PAnotherNetwork: a peer of another network is left at its first
// message.
func TestP2PAnotherNetwork(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			_, _ = c.Write(encodeMsg([4]byte{0xe3, 0xe1, 0xf3, 0xe8}, "version", peerVersion(1)))
			_, _ = io.Copy(io.Discard, c)
			_ = c.Close()
		}
	}()
	p := testchain.Params(t)
	tr := testchain.Open(t, p)
	runP2P(t, tr, ln.Addr().String())
	until(t, "the error shown", func() bool { return strings.Contains(tr.Stats().Sources["p2p"].Err, "another network") })
}

// TestP2PPingsAndAnswersPing: the poll pings the peer; the peer's ping is
// answered with its nonce.
func TestP2PPingsAndAnswersPing(t *testing.T) {
	p := testchain.Params(t)
	hs := []chain.Header{p.Genesis}
	peer := newStubPeer(t, hs)
	tr := testchain.Open(t, p)
	src := &P2P{Addr: peer.addr(), Magic: testMagic, Poll: 30 * time.Millisecond, Version: "test"}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { _ = src.Run(ctx, tr); close(done) }()
	defer func() { cancel(); <-done }()
	until(t, "pinged", func() bool { _, pongs, _, _ := peer.stat(); return pongs >= 2 })
}

func TestP2PCodec(t *testing.T) {
	for _, v := range []uint64{0, 0xfc, 0xfd, 0xffff, 0x10000, 0xffffffff, 0x100000000} {
		var b bytes.Buffer
		writeVarInt(&b, v)
		got, err := readVarInt(bytes.NewReader(b.Bytes()))
		if err != nil || got != v {
			t.Errorf("%d: %d %v", v, got, err)
		}
	}
	msg := encodeMsg(testMagic, "ping", []byte{1, 2, 3, 4, 5, 6, 7, 8})
	m, err := readMsg(bytes.NewReader(msg), testMagic)
	if err != nil || m.cmd != "ping" || len(m.payload) != 8 {
		t.Fatalf("%+v %v", m, err)
	}
	msg[len(msg)-1]++
	if _, err := readMsg(bytes.NewReader(msg), testMagic); err == nil || !strings.Contains(err.Error(), "checksum") {
		t.Fatalf("a wrong checksum: %v", err)
	}
	if v, h, err := parseVersion(peerVersion(12345)); err != nil || h != 12345 || v != 70016 {
		t.Fatalf("version %d, start height %d %v", v, h, err)
	}
	if _, _, err := parseVersion(peerVersion(1)[:50]); err == nil {
		t.Fatal("a short version read")
	}
}

// TestP2PTwoPeers: two peers of one chain each catch the tracker up; the one
// that falls behind the other asks on from the tracker's tip instead of
// reading headers already held, and neither is left.
func TestP2PTwoPeers(t *testing.T) {
	p := testchain.Params(t)
	up := testchain.Open(t, p)
	hs := append([]chain.Header{p.Genesis}, testchain.Grow(t, up, p.Genesis, 0, 12000, 1)...)
	a, b := newStubPeer(t, hs), newStubPeer(t, hs)
	tr := testchain.Open(t, p)
	srcA := &P2P{Label: "p2p", Addr: a.addr(), Magic: testMagic, Poll: time.Hour, Version: "test"}
	srcB := &P2P{Label: "p2p-2", Addr: b.addr(), Magic: testMagic, Poll: time.Hour, Version: "test"}
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	for _, s := range []*P2P{srcA, srcB} {
		wg.Add(1)
		go func() { defer wg.Done(); _ = s.Run(ctx, tr) }()
	}
	defer func() { cancel(); wg.Wait() }()
	until(t, "catch up", func() bool { return tr.Tip().Hash == hs[12000].Hash() })
	until(t, "both claim the tip", func() bool {
		st := tr.Stats().Sources
		return st["p2p"].Claimed == 12000 && st["p2p-2"].Claimed == 12000
	})
	for _, name := range []string{"p2p", "p2p-2"} {
		if st := tr.Stats().Sources[name]; st.Err != "" {
			t.Errorf("%s: %q", name, st.Err)
		}
	}
	for _, peer := range []*stubPeer{a, b} {
		if _, _, conns, _ := peer.stat(); conns != 1 {
			t.Errorf("%d connections, want 1", conns)
		}
	}
}

// TestP2PHostileInv: an inv whose count wraps when multiplied, or exceeds
// its body, is refused at once (it once spun for ever).
func TestP2PHostileInv(t *testing.T) {
	p := testchain.Params(t)
	ss := &p2pSession{src: &P2P{Magic: testMagic}, t: testchain.Open(t, p)}
	count := func(n uint64, body int) []byte {
		var b bytes.Buffer
		writeVarInt(&b, n)
		b.Write(make([]byte, body))
		return b.Bytes()
	}
	for name, msg := range map[string][]byte{
		"2^62, empty":      count(1<<62, 0),
		"2^62+1, 36 bytes": count(1<<62+1, 36),
		"max, 36 bytes":    count(^uint64(0), 36),
		"2, 36 bytes":      count(2, 36),
		"no count":         nil,
	} {
		done := make(chan error, 1)
		go func() { done <- ss.inv(msg) }()
		select {
		case err := <-done:
			if err == nil || !strings.Contains(err.Error(), "malformed inv") {
				t.Errorf("%s: %v", name, err)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("%s: inv did not return", name)
		}
	}
}

// rawPeer serves each connection with fn.
func rawPeer(t *testing.T, fn func(c net.Conn)) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() { defer func() { _ = c.Close() }(); fn(c) }()
		}
	}()
	return ln.Addr().String()
}

func runP2PWith(t *testing.T, src *P2P, tr *tracker.Tracker) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { _ = src.Run(ctx, tr); close(done) }()
	t.Cleanup(func() { cancel(); <-done })
}

// TestP2PHandshake: the handshake has one clock, however many messages
// arrive; a version below sendheaders and a verack before the version are
// refused.
func TestP2PHandshake(t *testing.T) {
	p := testchain.Params(t)
	cases := map[string]struct {
		serve func(c net.Conn)
		want  string
	}{
		"silent": {func(c net.Conn) { _, _ = io.Copy(io.Discard, c) }, "no version and verack within"},
		"junk, no verack": {func(c net.Conn) {
			for {
				if _, err := c.Write(encodeMsg(testMagic, "addr", []byte{0})); err != nil {
					return
				}
				time.Sleep(5 * time.Millisecond)
			}
		}, "no version and verack within"},
		"old protocol": {func(c net.Conn) {
			v := peerVersion(5)
			binary.LittleEndian.PutUint32(v[0:4], 70001)
			_, _ = c.Write(encodeMsg(testMagic, "version", v))
			_, _ = io.Copy(io.Discard, c)
		}, "protocol 70001, below 70012"},
		"verack first": {func(c net.Conn) {
			_, _ = c.Write(encodeMsg(testMagic, "verack", nil))
			_, _ = io.Copy(io.Discard, c)
		}, "verack before the version"},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			tr := testchain.Open(t, p)
			src := &P2P{Addr: rawPeer(t, c.serve), Magic: testMagic, Poll: time.Hour, Handshake: 100 * time.Millisecond, MinWait: time.Hour, Version: "test"}
			runP2PWith(t, src, tr)
			until(t, "the error: "+c.want, func() bool { return strings.Contains(tr.Stats().Sources["p2p"].Err, c.want) })
		})
	}
}

// TestP2PJunkKeepsNothingAlive: a peer that finishes the handshake, then
// sends only messages a header follower has no use for (no pong, no headers)
// is left after three polls.
func TestP2PJunkKeepsNothingAlive(t *testing.T) {
	p := testchain.Params(t)
	addr := rawPeer(t, func(c net.Conn) {
		if _, err := readMsg(c, testMagic); err != nil { // our version
			return
		}
		_, _ = c.Write(encodeMsg(testMagic, "version", peerVersion(0)))
		_, _ = c.Write(encodeMsg(testMagic, "verack", nil))
		go func() { _, _ = io.Copy(io.Discard, c) }()
		for {
			if _, err := c.Write(encodeMsg(testMagic, "addr", []byte{0})); err != nil {
				return
			}
			time.Sleep(2 * time.Millisecond)
		}
	})
	tr := testchain.Open(t, p)
	src := &P2P{Addr: addr, Magic: testMagic, Poll: 20 * time.Millisecond, MinWait: time.Hour, Version: "test"}
	runP2PWith(t, src, tr)
	until(t, "the peer left", func() bool {
		return strings.Contains(tr.Stats().Sources["p2p"].Err, "answered no ping and brought no headers")
	})
}
