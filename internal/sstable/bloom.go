// A bloom filter answers "is this key in the table?" with either "certainly
// not" or "maybe", using a few bits per key. It lets Get skip a table without
// reading a data block.
//
// It is stored as the bit array followed by one byte holding the number of
// probes, in a block with the usual checksum. Because it lives on disk, neither
// the hash nor the bit layout may change.

package sstable

import "hash/fnv"

const (
	bloomBitsPerKey = 10
	bloomProbes     = 7  // close to bitsPerKey * ln 2, which minimizes false positives
	bloomMinBits    = 64 // a tiny filter would give far too many false positives
	bloomMaxProbes  = 30 // anything larger is not a filter we wrote
)

// keyHash hashes a user key. It must give the same result in every process, so
// hash/maphash, which is seeded randomly, cannot be used.
func keyHash(key []byte) uint64 {
	f := fnv.New64a()
	f.Write(key) // never fails
	// FNV barely mixes the last bytes of a key into the high bits, so keys that
	// differ only at the end would set related bits. The MurmurHash3 finalizer
	// spreads every input bit over the whole result.
	h := f.Sum64()
	h ^= h >> 33
	h *= 0xff51afd7ed558ccd
	h ^= h >> 33
	h *= 0xc4ceb9fe1a85ec53
	h ^= h >> 33
	return h
}

// probe returns the i-th bit position for hash in a filter of numBits bits.
// The two halves of the hash act as two independent hash functions.
func probe(hash uint64, i int, numBits uint64) uint64 {
	low, high := hash&0xffffffff, hash>>32
	return (low + uint64(i)*high) % numBits
}

// buildFilter returns the filter for the keys with these hashes.
func buildFilter(hashes []uint64) []byte {
	numBytes := (max(bloomMinBits, len(hashes)*bloomBitsPerKey) + 7) / 8
	f := make([]byte, numBytes+1)
	bits := f[:numBytes]
	for _, h := range hashes {
		for i := 0; i < bloomProbes; i++ {
			p := probe(h, i, uint64(numBytes)*8)
			bits[p/8] |= 1 << (p % 8)
		}
	}
	f[numBytes] = bloomProbes
	return f
}

// bloomFilter is a parsed filter. A nil bloomFilter means "no filter".
type bloomFilter []byte

// parseFilter checks the contents of a filter block. The result aliases them.
func parseFilter(contents []byte) (bloomFilter, error) {
	if len(contents) < 2 {
		return nil, ErrCorrupt
	}
	if k := contents[len(contents)-1]; k == 0 || k > bloomMaxProbes {
		return nil, ErrCorrupt
	}
	return bloomFilter(contents), nil
}

// mayContain returns false only if key was certainly not added.
func (f bloomFilter) mayContain(key []byte) bool {
	if f == nil {
		return true
	}
	bits, probes := f[:len(f)-1], int(f[len(f)-1])
	h := keyHash(key)
	for i := 0; i < probes; i++ {
		p := probe(h, i, uint64(len(bits))*8)
		if bits[p/8]&(1<<(p%8)) == 0 {
			return false
		}
	}
	return true
}
