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
