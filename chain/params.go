package chain

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
)

// Params are one network's rules, as far as headers alone can be held to
// them.
type Params struct {
	// Name is the profile's name: "main", "test", or a private chain's own.
	Name string
	// Genesis is the header at height 0.
	Genesis Header
	// PowLimit is the easiest target the network allows, in compact form.
	PowLimit uint32
	// Retarget says whether the difficulty rule (see NextBits) is enforced
	// above DAAHeight. A private chain that mines at a fixed or free
	// difficulty turns it off, and then only work, linkage and MinBits hold.
	Retarget bool
	// DAAHeight is the height of the last header before the current
	// difficulty rule took force: headers above it are held to the rule.
	// Headers at or below it are held to work, linkage and the checkpoint.
	DAAHeight uint32
	// MinDifficultyGap is the test network's exception: a header whose time
	// is more than this many seconds after its parent's may be mined at
	// PowLimit. Zero means the network has no such exception.
	MinDifficultyGap uint32
	// MinBits is a floor for a chain without the difficulty rule: a header
	// that declares an easier target is refused. Zero is no floor.
	MinBits uint32
	// Checkpoints are headers the release was built knowing, lowest first.
	// The best chain must contain every one; nothing at or below one the
	// chain has passed is ever replaced; and nothing is answered until the
	// chain has passed the last. Each is an ancestor of the last, so the
	// earlier ones add nothing to what is trusted: they are where a tracker
	// that was fed another chain finds out, and how far back it has to go.
	Checkpoints []Checkpoint
	// MinWork is the least cumulative work a chain must show before
	// anything is answered from it. Nil is none.
	MinWork *big.Int
	// Magic is the four bytes that start every message of the network's
	// node protocol, in the order they are sent. Zero is not said: a p2p
	// source cannot be used.
	Magic [4]byte
	// Port is the node protocol's usual port, for a p2p peer given without
	// one. Zero is not said.
	Port uint16
}

// Checkpoint is a height and the hash the chain has there.
type Checkpoint struct {
	Height uint32
	Hash   Hash
}

// Last is the highest checkpoint, nil when the profile has none.
func (p *Params) Last() *Checkpoint {
	if len(p.Checkpoints) == 0 {
		return nil
	}
	return &p.Checkpoints[len(p.Checkpoints)-1]
}

func mustHeader(s string) Header {
	b, err := hex.DecodeString(s)
	if err != nil || len(b) != Size {
		panic("chain: bad header constant")
	}
	return Header(b)
}

func mustHash(s string) Hash {
	h, err := ParseHash(s)
	if err != nil {
		panic(err)
	}
	return h
}

func mustWork(s string) *big.Int {
	w, ok := new(big.Int).SetString(s, 16)
	if !ok {
		panic("chain: bad work constant")
	}
	return w
}

// Custom reads a private chain's profile from JSON:
//
//	{"name": "lab", "genesis": "<160 hex>", "pow_limit": "207fffff",
//	 "retarget": false, "daa_height": 0, "min_bits": "207fffff",
//	 "magic": "dab5bffa", "port": 18444}
//
// Only name and genesis are required. magic (the node protocol's message
// start, as sent) and port are needed only by a p2p source. pow_limit defaults to 207fffff (the
// regression-test limit). A private chain has no compiled checkpoint.
func Custom(data []byte) (*Params, error) {
	var c struct {
		Name      string `json:"name"`
		Genesis   string `json:"genesis"`
		PowLimit  string `json:"pow_limit"`
		Retarget  bool   `json:"retarget"`
		DAAHeight uint32 `json:"daa_height"`
		MinBits   string `json:"min_bits"`
		MinGap    uint32 `json:"min_difficulty_gap"`
		Magic     string `json:"magic"`
		Port      uint16 `json:"port"`
	}
	if err := json.Unmarshal(data, &c); err != nil {
		return nil, fmt.Errorf("chain: profile: %w", err)
	}
	if c.Name == "" || c.Name == "main" || c.Name == "test" {
		return nil, errors.New("chain: profile: a private chain needs a name of its own")
	}
	// The name is part of a file's name and is what the network routes
	// answer.
	if len(c.Name) > 32 {
		return nil, errors.New("chain: profile: a name is at most 32 characters")
	}
	for _, r := range c.Name {
		if (r < 'a' || r > 'z') && (r < '0' || r > '9') && r != '-' {
			return nil, errors.New("chain: profile: a name is lower-case letters, digits and hyphens")
		}
	}
	g, err := hex.DecodeString(c.Genesis)
	if err != nil || len(g) != Size {
		return nil, errors.New("chain: profile: genesis is 160 hex characters")
	}
	p := &Params{Name: c.Name, Genesis: Header(g), PowLimit: 0x207fffff, Retarget: c.Retarget, DAAHeight: c.DAAHeight, MinDifficultyGap: c.MinGap, Port: c.Port}
	if c.Magic != "" {
		m, err := hex.DecodeString(c.Magic)
		if err != nil || len(m) != 4 || [4]byte(m) == [4]byte{} {
			return nil, errors.New("chain: profile: magic is 8 hex characters, not all zero")
		}
		p.Magic = [4]byte(m)
	}
	for _, f := range []struct {
		s   string
		dst *uint32
	}{{c.PowLimit, &p.PowLimit}, {c.MinBits, &p.MinBits}} {
		if f.s == "" {
			continue
		}
		b, err := hex.DecodeString(f.s)
		if err != nil || len(b) != 4 {
			return nil, errors.New("chain: profile: bits are 8 hex characters")
		}
		*f.dst = uint32(b[0])<<24 | uint32(b[1])<<16 | uint32(b[2])<<8 | uint32(b[3])
	}
	for _, bits := range []uint32{p.PowLimit, p.MinBits} {
		if bits == 0 {
			continue
		}
		if _, err := Target(bits); err != nil {
			return nil, fmt.Errorf("chain: profile: %08x: %w", bits, err)
		}
	}
	return p, nil
}
