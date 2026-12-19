package source

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"sync"
	"time"

	"github.com/lightwebinc/bheader/chain"
	"github.com/lightwebinc/bheader/tracker"
)

// Lane takes headers pushed by the network: a delivery edge, which derives
// each header from the block announce it receives and checks its work, dials
// this listener and writes every header as 80 bare bytes, one after the
// other (the BRC-135 header lane's form). Nothing is asked of anyone.
//
// A lane only brings new headers as they are mined. Catch-up after downtime,
// and a second opinion, come from sources of another kind beside it: a
// header whose parent the tracker does not hold yet is refused, counted and
// skipped, and arrives again through the source that catches up.
//
// The listener is on loopback only: whatever reaches it is offered to the
// tracker, which checks every header, but a lane is a pipe between two
// processes on one host and nothing else.
type Lane struct {
	// Label is the source's name. Empty is "lane".
	Label string
	// Addr is where to listen, a loopback host:port such as
	// 127.0.0.1:8091.
	Addr string

	mu sync.Mutex
	ln net.Listener
}

// Name is the source's label.
func (s *Lane) Name() string {
	if s.Label != "" {
		return s.Label
	}
	return "lane"
}

// CheckLoopback refuses an address that is not a loopback host:port.
func CheckLoopback(addr string) error {
	ap, err := netip.ParseAddrPort(addr)
	if err != nil {
		return fmt.Errorf("lane %q: want a loopback address and port, such as 127.0.0.1:8091: %w", addr, err)
	}
	if !ap.Addr().IsLoopback() {
		return fmt.Errorf("lane %q: listens on loopback only", addr)
	}
	return nil
}

// ListenAddr returns the bound address, or nil before Run binds.
func (s *Lane) ListenAddr() net.Addr {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ln == nil {
		return nil
	}
	return s.ln.Addr()
}

// Run listens until ctx ends.
func (s *Lane) Run(ctx context.Context, t *tracker.Tracker) error {
	if err := CheckLoopback(s.Addr); err != nil {
		return err
	}
	// The address may still be held, by a process this one replaces: keep
	// trying, so the lane is never left dead until the next restart.
	var lc net.ListenConfig
	var ln net.Listener
	for {
		var err error
		if ln, err = lc.Listen(ctx, "tcp", s.Addr); err == nil {
			break
		}
		t.Report(s.Name(), 0, fmt.Errorf("lane: %w", err))
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(time.Second):
		}
	}
	s.mu.Lock()
	s.ln = ln
	s.mu.Unlock()
	t.Report(s.Name(), 0, nil)

	var wg sync.WaitGroup
	conns := map[net.Conn]struct{}{}
	var cmu sync.Mutex
	go func() {
		<-ctx.Done()
		_ = ln.Close()
		cmu.Lock()
		for c := range conns {
			_ = c.Close()
		}
		cmu.Unlock()
	}()
	for {
		c, err := ln.Accept()
		if err != nil {
			if ctx.Err() != nil {
				wg.Wait()
				return nil
			}
			var ne net.Error
			if errors.As(err, &ne) && ne.Timeout() {
				continue
			}
			wg.Wait()
			return fmt.Errorf("lane: accept: %w", err)
		}
		cmu.Lock()
		if ctx.Err() != nil {
			cmu.Unlock()
			_ = c.Close()
			continue
		}
		conns[c] = struct{}{}
		cmu.Unlock()
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() {
				cmu.Lock()
				delete(conns, c)
				cmu.Unlock()
				_ = c.Close()
			}()
			s.serve(c, t)
		}()
	}
}

// serve reads one connection to its end. The stream has no framing but its
// fixed size, so a connection that ends inside a header leaves nothing to
// resync on, and the next connection starts clean.
func (s *Lane) serve(c net.Conn, t *tracker.Tracker) {
	var h chain.Header // an array: Offer takes its own copy
	for {
		if _, err := io.ReadFull(c, h[:]); err != nil {
			return
		}
		_, err := t.Offer(h, s.Name())
		// A refusal is the tracker's verdict on one header, already counted
		// by reason; the lane carries on with the next.
		t.Report(s.Name(), 0, laneErr(err))
	}
}

// laneErr is what the source's status shows after a header: a parent not
// held yet is the normal state of a lane beside a catching-up follower, not
// a fault of the lane.
func laneErr(err error) error {
	if err == nil || errors.Is(err, tracker.ErrOrphan) {
		return nil
	}
	return err
}
