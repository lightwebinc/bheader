package source

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"sync/atomic"
	"time"

	"github.com/lightwebinc/bheader/chain"
	"github.com/lightwebinc/bheader/tracker"
)

// P2P follows one node over the node protocol itself, with no HTTP service
// in between: any listening node of the network, which runs no asset
// service and serves no chaintracks routes, is a source.
//
// It opens one connection, says version and verack, asks the node to
// announce new blocks by their headers (sendheaders), and asks for the
// headers after the tracker's chain (getheaders, naming that chain by the
// same block locator as the teranode source). A node answers with at most
// 2,000 headers a message, from the common ancestor on, so a tracker on a
// branch is brought onto the node's chain the same way as one that is
// behind; a full answer is asked on from its last header. New tips arrive
// as headers, or as an inv, which is answered with getheaders.
//
// Every peer is a source of its own: a peer that lies is counted, refused
// and left on its own. A message over 1 MiB, an answer of more than 2,000
// headers, a message of another network or with a wrong checksum, and a
// header the tracker refuses for anything but a missing parent close the
// connection; it is opened again after a wait that doubles each time, up to
// MaxWait.
type P2P struct {
	// Label is the source's name. Empty is "p2p".
	Label string
	// Addr is the peer, host:port.
	Addr string
	// Magic is the network's message start (chain.Params.Magic).
	Magic [4]byte
	// Poll is how often the peer is pinged and asked for headers it may
	// not have announced. Zero is 2 minutes. A connection that brings
	// nothing for three times as long is closed.
	Poll time.Duration
	// MinWait and MaxWait bound the wait before a connection is opened
	// again. Zero is 5 s and 10 min.
	MinWait, MaxWait time.Duration
	// Version is this process's version, sent in its user agent.
	Version string
}

// The node protocol's numbers this source uses.
const (
	p2pProtocol   = 70016 // the protocol version said: the node's own
	p2pMaxPayload = 1 << 20
	p2pMaxHeaders = 2000
	p2pMsgBlock   = 2 // an inv entry's type for a block
	p2pHeaderSize = 24
	// p2pOrphans is how many answers in a row may connect to nothing held
	// before the peer is taken to be on another chain.
	p2pOrphans = 3
	// p2pAskAgain is how long an unanswered getheaders holds back
	// another.
	p2pAskAgain = time.Minute
)

// Name is the source's label.
func (s *P2P) Name() string {
	if s.Label != "" {
		return s.Label
	}
	return "p2p"
}

// Run follows the peer until ctx ends.
func (s *P2P) Run(ctx context.Context, t *tracker.Tracker) error {
	if s.Magic == ([4]byte{}) {
		return errors.New("p2p: the network's profile says no magic")
	}
	minWait, maxWait := s.MinWait, s.MaxWait
	if minWait == 0 {
		minWait = 5 * time.Second
	}
	if maxWait == 0 {
		maxWait = 10 * time.Minute
	}
	wait := minWait
	for {
		start := time.Now()
		sess := &p2pSession{src: s, t: t}
		err := sess.run(ctx)
		if ctx.Err() != nil {
			return nil
		}
		t.Report(s.Name(), sess.claimed, fmt.Errorf("p2p %s: %w", s.Addr, err))
		// A connection that held for a while and closed is not a fault
		// to back off from; one that fails at once is.
		if sess.ready.Load() && time.Since(start) > time.Minute {
			wait = minWait
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(wait):
		}
		wait = min(2*wait, maxWait)
	}
}

// p2pSession is one connection.
type p2pSession struct {
	src     *P2P
	t       *tracker.Tracker
	c       net.Conn
	claimed uint32
	ready   atomic.Bool // version and verack exchanged

	asked   time.Time   // when getheaders was sent and not yet answered
	askedAt uint32      // the tracker's tip height then
	more    bool        // ask again once the answer is in
	last    *chain.Hash // a full answer's last header: ask on from it
	orphans int         // answers in a row that connected to nothing
	idle    int         // full answers in a row that brought nothing new
}

type p2pMsg struct {
	cmd     string
	payload []byte
}

func (ss *p2pSession) run(ctx context.Context) error {
	poll := ss.src.Poll
	if poll == 0 {
		poll = 2 * time.Minute
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	d := net.Dialer{Timeout: 30 * time.Second}
	c, err := d.DialContext(ctx, "tcp", ss.src.Addr)
	if err != nil {
		return err
	}
	ss.c = c
	defer func() { _ = c.Close() }()
	// The reader leaves when the connection closes.
	stop := context.AfterFunc(ctx, func() { _ = c.Close() })
	defer stop()

	msgs := make(chan p2pMsg)
	failed := make(chan error, 1)
	go func() {
		for {
			// The handshake has 30 s; after it, the pings keep a working
			// peer talking.
			limit := 3 * poll
			if !ss.ready.Load() {
				limit = 30 * time.Second
			}
			_ = c.SetReadDeadline(time.Now().Add(limit))
			m, err := readMsg(c, ss.src.Magic)
			if err != nil {
				failed <- err
				return
			}
			select {
			case msgs <- m:
			case <-ctx.Done():
				return
			}
		}
	}()

	if err := ss.send("version", ss.version()); err != nil {
		return err
	}
	tick := time.NewTicker(poll)
	defer tick.Stop()
	gotVersion, gotVerack := false, false
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case err := <-failed:
			return err
		case <-tick.C:
			if !ss.ready.Load() {
				continue
			}
			var nonce [8]byte
			_, _ = rand.Read(nonce[:])
			if err := ss.send("ping", nonce[:]); err != nil {
				return err
			}
			if err := ss.ask(); err != nil {
				return err
			}
		case m := <-msgs:
			switch m.cmd {
			case "version":
				if gotVersion {
					return errors.New("a second version")
				}
				gotVersion = true
				h, err := startHeight(m.payload)
				if err != nil {
					return err
				}
				ss.claimed = h
				if err := ss.send("verack", nil); err != nil {
					return err
				}
			case "verack":
				gotVerack = true
			case "ping":
				if len(m.payload) == 8 {
					if err := ss.send("pong", m.payload); err != nil {
						return err
					}
				}
			case "headers":
				if !ss.ready.Load() {
					continue
				}
				if err := ss.headers(m.payload); err != nil {
					return err
				}
			case "inv":
				if !ss.ready.Load() {
					continue
				}
				if err := ss.inv(m.payload); err != nil {
					return err
				}
			}
			// Everything else (addr, protoconf, feefilter, sendcmpct, the
			// peer's own getheaders) asks nothing of a header follower.
			if !ss.ready.Load() && gotVersion && gotVerack {
				ss.ready.Store(true)
				ss.src.report(ss)
				if err := ss.send("sendheaders", nil); err != nil {
					return err
				}
				if err := ss.ask(); err != nil {
					return err
				}
			}
		}
	}
}

func (s *P2P) report(ss *p2pSession) { ss.t.Report(s.Name(), ss.claimed, nil) }

// version is this side's version message: no services, no address, the
// tracker's height, and no transactions relayed.
func (ss *p2pSession) version() []byte {
	var b bytes.Buffer
	le := func(v any) { _ = binary.Write(&b, binary.LittleEndian, v) }
	le(int32(p2pProtocol))
	le(uint64(0))             // services
	le(time.Now().Unix())     // timestamp
	b.Write(make([]byte, 26)) // the peer's address: not said
	b.Write(make([]byte, 26)) // this side's address: not said
	var nonce [8]byte
	_, _ = rand.Read(nonce[:])
	b.Write(nonce[:])
	ua := "/bheaderd:" + ss.src.Version + "/"
	writeVarInt(&b, uint64(len(ua)))
	b.WriteString(ua)
	le(int32(ss.t.Tip().Height)) //nolint:gosec // a height fits
	b.WriteByte(0)               // relay: no transactions
	return b.Bytes()
}

// startHeight reads the height a version message says the peer has.
func startHeight(p []byte) (uint32, error) {
	const fixed = 4 + 8 + 8 + 26 + 26 + 8
	if len(p) < fixed+1 {
		return 0, errors.New("a short version")
	}
	r := bytes.NewReader(p[fixed:])
	n, err := readVarInt(r)
	if err != nil || n > 256 || uint64(r.Len()) < n+4 {
		return 0, errors.New("a version with a bad user agent")
	}
	_, _ = r.Seek(int64(n), io.SeekCurrent) //nolint:gosec // at most 256
	var h int32
	_ = binary.Read(r, binary.LittleEndian, &h)
	if h < 0 {
		h = 0
	}
	return uint32(h), nil
}

// ask sends getheaders, naming the tracker's chain, unless one is already
// out and not yet late: then it is sent once the answer is in.
func (ss *p2pSession) ask() error {
	if !ss.asked.IsZero() && time.Since(ss.asked) < p2pAskAgain {
		ss.more = true
		return nil
	}
	var b bytes.Buffer
	_ = binary.Write(&b, binary.LittleEndian, uint32(p2pProtocol))
	loc := locatorHashes(ss.t)
	if ss.last != nil {
		loc = append([]chain.Hash{*ss.last}, loc...)
	}
	writeVarInt(&b, uint64(len(loc)))
	for _, h := range loc {
		b.Write(h[:])
	}
	b.Write(make([]byte, 32)) // no stop: as many as the peer sends
	ss.asked, ss.askedAt, ss.more = time.Now(), ss.t.Tip().Height, false
	return ss.send("getheaders", b.Bytes())
}

// headers offers a headers message to the tracker and decides whether to
// ask for more.
func (ss *p2pSession) headers(p []byte) error {
	r := bytes.NewReader(p)
	n, err := readVarInt(r)
	if err != nil {
		return errors.New("a headers message without a count")
	}
	if n > p2pMaxHeaders {
		return fmt.Errorf("a headers message of %d headers", n)
	}
	data := make([]byte, 0, int(n)*chain.Size) //nolint:gosec // at most 2,000
	for range n {
		var h [chain.Size]byte
		if _, err := io.ReadFull(r, h[:]); err != nil {
			return errors.New("a short headers message")
		}
		if _, err := readVarInt(r); err != nil { // the transaction count, 0
			return errors.New("a short headers message")
		}
		data = append(data, h[:]...)
	}
	if r.Len() != 0 {
		return errors.New("a headers message with bytes after its headers")
	}
	answered := !ss.asked.IsZero()
	ss.asked = time.Time{}
	if n == 0 {
		// Nothing after the locator: the peer has nothing this chain
		// lacks.
		ss.last = nil
		ss.src.report(ss)
		return ss.again(false)
	}
	taken, fresh, err := ss.t.OfferAll(data, ss.src.Name())
	switch {
	case err == nil:
		ss.orphans = 0
	case errors.Is(err, tracker.ErrOrphan) && taken == 0:
		// A new tip whose parent is not held, or an answer that does not
		// connect: ask from the tracker's chain. A peer whose answers to
		// the locator never connect follows another chain.
		if answered {
			if ss.orphans++; ss.orphans >= p2pOrphans {
				return errors.New("the peer's headers connect to nothing held: it follows another chain")
			}
		}
		ss.last = nil
		return ss.again(true)
	case errors.Is(err, tracker.ErrOrphan):
		// The peer's chain changed inside one answer: ask again.
		ss.last = nil
		return ss.again(true)
	default:
		return fmt.Errorf("a header was refused (%s)", tracker.Reason(err))
	}
	end := chain.Header(data[len(data)-chain.Size:])
	if in, ok := ss.t.ByHash(end.Hash()); ok && in.Height > ss.claimed {
		ss.claimed = in.Height
	}
	ss.src.report(ss)
	if n < p2pMaxHeaders {
		ss.last = nil
		ss.idle = 0
		return ss.again(false)
	}
	// A full answer: there may be more. Where another source, a faster
	// peer above all, has brought the tracker past it along the same
	// chain, ask on from the tracker's tip, not through headers it holds.
	hash := end.Hash()
	ss.last = &hash
	if fresh == 0 {
		// Asked from a tip nobody has moved since, a peer answers with
		// headers above it: one that answers with headers held, on the
		// best chain or a branch, again and again, is left.
		moved := ss.t.Tip().Height != ss.askedAt
		if _, onBest := ss.t.ByHash(hash); onBest {
			ss.last = nil
			if moved {
				return ss.again(true)
			}
		}
		if ss.idle++; ss.idle > 1+tracker.MaxBranch/p2pMaxHeaders {
			return errors.New("the peer keeps answering with headers already held")
		}
	} else {
		ss.idle = 0
	}
	return ss.again(true)
}

// again asks for headers if need is set or a request was held back.
func (ss *p2pSession) again(need bool) error {
	if need || ss.more {
		return ss.ask()
	}
	return nil
}

// inv asks for headers when the peer announces a block the tracker does not
// hold.
func (ss *p2pSession) inv(p []byte) error {
	r := bytes.NewReader(p)
	n, err := readVarInt(r)
	if err != nil || uint64(r.Len()) != n*36 {
		return errors.New("a malformed inv")
	}
	for range n {
		var e [36]byte
		_, _ = io.ReadFull(r, e[:])
		if binary.LittleEndian.Uint32(e[:4]) != p2pMsgBlock {
			continue
		}
		if !ss.t.Holds(chain.Hash(e[4:])) {
			ss.last = nil
			return ss.ask()
		}
	}
	return nil
}

func (ss *p2pSession) send(cmd string, payload []byte) error {
	_ = ss.c.SetWriteDeadline(time.Now().Add(30 * time.Second))
	_, err := ss.c.Write(encodeMsg(ss.src.Magic, cmd, payload))
	return err
}

// encodeMsg frames a message: magic, command, length, checksum, payload.
func encodeMsg(magic [4]byte, cmd string, payload []byte) []byte {
	b := make([]byte, p2pHeaderSize, p2pHeaderSize+len(payload))
	copy(b[0:4], magic[:])
	copy(b[4:16], cmd)
	binary.LittleEndian.PutUint32(b[16:20], uint32(len(payload))) //nolint:gosec // our own messages are small
	sum := checksum(payload)
	copy(b[20:24], sum[:])
	return append(b, payload...)
}

func checksum(p []byte) [4]byte {
	a := sha256.Sum256(p)
	a = sha256.Sum256(a[:])
	return [4]byte(a[:4])
}

// readMsg reads one message, and refuses one of another network, one over
// p2pMaxPayload (an extended message among them) and one whose checksum is
// wrong.
func readMsg(r io.Reader, magic [4]byte) (p2pMsg, error) {
	var h [p2pHeaderSize]byte
	if _, err := io.ReadFull(r, h[:]); err != nil {
		return p2pMsg{}, err
	}
	if [4]byte(h[0:4]) != magic {
		return p2pMsg{}, fmt.Errorf("a message of another network (magic %x)", h[0:4])
	}
	cmd := string(bytes.TrimRight(h[4:16], "\x00"))
	for _, c := range []byte(cmd) {
		if c < 0x20 || c > 0x7e {
			return p2pMsg{}, errors.New("a message with a malformed command")
		}
	}
	n := binary.LittleEndian.Uint32(h[16:20])
	if n > p2pMaxPayload {
		return p2pMsg{}, fmt.Errorf("a %q message of %d bytes, over %d", cmd, n, p2pMaxPayload)
	}
	p := make([]byte, n)
	if _, err := io.ReadFull(r, p); err != nil {
		return p2pMsg{}, err
	}
	if checksum(p) != [4]byte(h[20:24]) {
		return p2pMsg{}, fmt.Errorf("a %q message with a wrong checksum", cmd)
	}
	return p2pMsg{cmd: cmd, payload: p}, nil
}

func writeVarInt(b *bytes.Buffer, v uint64) {
	switch {
	case v < 0xfd:
		b.WriteByte(byte(v))
	case v <= 0xffff:
		b.WriteByte(0xfd)
		_ = binary.Write(b, binary.LittleEndian, uint16(v))
	case v <= 0xffffffff:
		b.WriteByte(0xfe)
		_ = binary.Write(b, binary.LittleEndian, uint32(v))
	default:
		b.WriteByte(0xff)
		_ = binary.Write(b, binary.LittleEndian, v)
	}
}

func readVarInt(r *bytes.Reader) (uint64, error) {
	first, err := r.ReadByte()
	if err != nil {
		return 0, err
	}
	var size int
	switch first {
	case 0xfd:
		size = 2
	case 0xfe:
		size = 4
	case 0xff:
		size = 8
	default:
		return uint64(first), nil
	}
	var buf [8]byte
	if _, err := io.ReadFull(r, buf[:size]); err != nil {
		return 0, err
	}
	return binary.LittleEndian.Uint64(buf[:]), nil
}
