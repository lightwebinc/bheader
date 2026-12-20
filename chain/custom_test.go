package chain

import (
	"encoding/hex"
	"fmt"
	"strings"
	"testing"
)

// A profile's name becomes a file's name and the network's answer.
func TestCustomHoldsTheNameToItsForm(t *testing.T) {
	genesis := hex.EncodeToString(make([]byte, Size))
	profile := func(name string) []byte {
		return []byte(fmt.Sprintf(`{"name": %q, "genesis": %q}`, name, genesis))
	}
	for _, name := range []string{"lab", "regtest", "dev-2"} {
		if p, err := Custom(profile(name)); err != nil || p.Name != name {
			t.Errorf("%q: %v", name, err)
		}
	}
	for _, name := range []string{"", "main", "test", "../x", "a/b", "Lab", "a b", "a.b", strings.Repeat("a", 33)} {
		if _, err := Custom(profile(name)); err == nil {
			t.Errorf("%q made a profile", name)
		}
	}
}

// A profile may say its node protocol's magic and port, for a p2p source.
func TestCustomMagicAndPort(t *testing.T) {
	genesis := hex.EncodeToString(make([]byte, Size))
	p, err := Custom([]byte(fmt.Sprintf(`{"name": "regtest", "genesis": %q, "magic": "dab5bffa", "port": 18444}`, genesis)))
	if err != nil {
		t.Fatal(err)
	}
	if p.Magic != [4]byte{0xda, 0xb5, 0xbf, 0xfa} || p.Port != 18444 {
		t.Fatalf("magic %x port %d", p.Magic, p.Port)
	}
	if p, err := Custom([]byte(fmt.Sprintf(`{"name": "lab", "genesis": %q}`, genesis))); err != nil || p.Magic != [4]byte{} || p.Port != 0 {
		t.Fatalf("no magic: %v %x %d", err, p.Magic, p.Port)
	}
	for _, m := range []string{"dab5bf", "dab5bffa00", "zzzzzzzz", "00000000"} {
		if _, err := Custom([]byte(fmt.Sprintf(`{"name": "lab", "genesis": %q, "magic": %q}`, genesis, m))); err == nil {
			t.Errorf("magic %q accepted", m)
		}
	}
	if Mainnet().Magic != [4]byte{0xe3, 0xe1, 0xf3, 0xe8} || Mainnet().Port != 8333 || Testnet().Magic != [4]byte{0xf4, 0xe5, 0xf3, 0xf4} || Testnet().Port != 18333 {
		t.Fatal("the compiled networks' magic or port")
	}
}
