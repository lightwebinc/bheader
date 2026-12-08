// Package chain is the arithmetic of block headers: the 80 bytes, their
// hash, the target their bits encode, the work a header proves, and the
// rule that says what the next target must be. It reads no network and no
// disk, and it imports only the standard library.
package chain

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"math/big"
)

// Size is a serialized block header.
const Size = 80

// Hash is a block hash or a merkle root in wire order: the bytes as they
// are hashed. Its display form is the same bytes reversed, in hex.
type Hash [32]byte

// String is the display form.
func (h Hash) String() string {
	var r [32]byte
	for i, b := range h {
		r[31-i] = b
	}
	return hex.EncodeToString(r[:])
}

// ParseHash reads the display form: 64 hex characters.
func ParseHash(s string) (Hash, error) {
	var h Hash
	if len(s) != 64 {
		return h, errors.New("chain: a hash is 64 hex characters")
	}
	b, err := hex.DecodeString(s)
	if err != nil {
		return h, errors.New("chain: a hash is 64 hex characters")
	}
	for i, c := range b {
		h[31-i] = c
	}
	return h, nil
}

// Header is one block header, as it is serialized.
type Header [Size]byte

// Version is the block version.
func (h *Header) Version() int32 { return int32(binary.LittleEndian.Uint32(h[0:4])) } //nolint:gosec // the field is signed on the wire

// Prev is the hash of the header before.
func (h *Header) Prev() Hash { return Hash(h[4:36]) }

// Root is the merkle root the header commits to.
func (h *Header) Root() Hash { return Hash(h[36:68]) }

// Time is the header's timestamp, in seconds.
func (h *Header) Time() uint32 { return binary.LittleEndian.Uint32(h[68:72]) }

// Bits is the compact form of the target the header claims to meet.
func (h *Header) Bits() uint32 { return binary.LittleEndian.Uint32(h[72:76]) }

// Nonce is the header's nonce.
func (h *Header) Nonce() uint32 { return binary.LittleEndian.Uint32(h[76:80]) }

// Hash is the header's hash: SHA-256 twice over the 80 bytes.
func (h *Header) Hash() Hash {
	a := sha256.Sum256(h[:])
	return sha256.Sum256(a[:])
}

// ErrBits is a compact target that is negative, zero or too large to be a
// 256-bit number.
var ErrBits = errors.New("chain: bits do not encode a target")

// Target is the number a header's hash must not exceed, from its compact
// form.
func Target(bits uint32) (*big.Int, error) {
	exp := bits >> 24
	mant := bits & 0x007fffff
	if bits&0x00800000 != 0 || mant == 0 {
		return nil, ErrBits
	}
	if exp > 34 || (mant > 0xff && exp > 33) || (mant > 0xffff && exp > 32) {
		return nil, ErrBits
	}
	t := new(big.Int).SetUint64(uint64(mant))
	if exp <= 3 {
		t.Rsh(t, uint(8*(3-exp)))
	} else {
		t.Lsh(t, uint(8*(exp-3)))
	}
	if t.Sign() == 0 {
		return nil, ErrBits
	}
	return t, nil
}

// Compact is the compact form of a target, as the consensus code writes it.
func Compact(t *big.Int) uint32 {
	size := uint32((t.BitLen() + 7) / 8) //nolint:gosec // at most 32
	var c uint32
	if size <= 3 {
		c = uint32(t.Uint64() << (8 * (3 - size))) //nolint:gosec // three bytes
	} else {
		c = uint32(new(big.Int).Rsh(t, uint(8*(size-3))).Uint64()) //nolint:gosec // three bytes
	}
	if c&0x00800000 != 0 {
		c >>= 8
		size++
	}
	return c | size<<24
}

var two256 = new(big.Int).Lsh(big.NewInt(1), 256)

// Work is the work one header at this target proves: the expected number
// of hashes to find one, 2^256 / (target + 1).
func Work(target *big.Int) *big.Int {
	d := new(big.Int).Add(target, big.NewInt(1))
	return d.Div(two256, d)
}

// Meets reports whether a hash, read as a number, is at or below target.
func Meets(hash Hash, target *big.Int) bool {
	var be [32]byte
	for i, b := range hash {
		be[31-i] = b
	}
	return new(big.Int).SetBytes(be[:]).Cmp(target) <= 0
}
