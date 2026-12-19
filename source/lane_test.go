package source

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/lightwebinc/bheader/chain"
	"github.com/lightwebinc/bheader/internal/testchain"
)

func TestLaneLoopbackOnly(t *testing.T) {
	for _, a := range []string{"0.0.0.0:8091", "[::]:8091", "192.0.2.1:8091", "localhost:8091", "nonsense"} {
		if err := CheckLoopback(a); err == nil {
			t.Errorf("%s accepted", a)
		}
	}
	for _, a := range []string{"127.0.0.1:8091", "[::1]:8091"} {
		if err := CheckLoopback(a); err != nil {
			t.Errorf("%s: %v", a, err)
		}
	}
}

// Headers pushed down the lane extend the chain; a header whose parent is not
// held is skipped without ending the connection or marking the source failed;
// a connection cut inside a header costs nothing on the next.
func TestLanePushes(t *testing.T) {
	p := testchain.Params(t)
	up := testchain.Open(t, p)
	hs := testchain.Grow(t, up, p.Genesis, 0, 6, 1)
	tr := testchain.Open(t, p)

	l := &Lane{Addr: "127.0.0.1:0"}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- l.Run(ctx, tr) }()
	var addr net.Addr
	for i := 0; addr == nil && i < 200; i++ {
		time.Sleep(5 * time.Millisecond)
		addr = l.ListenAddr()
	}
	if addr == nil {
		t.Fatal("lane did not bind")
	}
	send := func(b []byte) {
		t.Helper()
		c, err := net.Dial("tcp", addr.String())
		if err != nil {
			t.Fatal(err)
		}
		if _, err := c.Write(b); err != nil {
			t.Fatal(err)
		}
		_ = c.Close()
	}
	wait := func(height uint32) {
		t.Helper()
		for i := 0; i < 400; i++ {
			if tr.Tip().Height == height {
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
		t.Fatalf("tip %d, want %d", tr.Tip().Height, height)
	}

	// Heights 1 and 2, then 4 (its parent missing), then 3 and 5.
	var b []byte
	for _, i := range []int{0, 1, 3} {
		b = append(b, hs[i][:]...)
	}
	send(b)
	wait(2)
	send(append(append([]byte{}, hs[2][:]...), hs[4][:]...))
	wait(3) // 5's parent, 4, was skipped before 3 arrived
	// Half a header, then a whole one on a new connection.
	send(hs[3][:chain.Size/2])
	send(append(append([]byte{}, hs[3][:]...), hs[4][:]...))
	wait(5)

	st := tr.Stats().Sources["lane"]
	if st.Err != "" {
		t.Fatalf("source shows an error: %s", st.Err)
	}
	if st.Refused["orphan"] != 2 || len(st.Refused) != 1 {
		t.Fatalf("refusals %+v, want two orphans and nothing else", st.Refused)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}
