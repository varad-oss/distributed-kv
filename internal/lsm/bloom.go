package lsm

import "encoding/binary"

// hashKey is a 64-bit hash that is stable across processes and platforms,
// because its output is baked into files on disk.
func hashKey(b []byte) uint64 {
	const m = 0x9fb21c651e98df25
	h := uint64(len(b)) * m
	for len(b) >= 8 {
		h = mix(h ^ binary.LittleEndian.Uint64(b))
		b = b[8:]
	}
	var tail uint64
	for i, c := range b {
		tail |= uint64(c) << (8 * i)
	}
	return mix(h ^ tail)
}

func mix(h uint64) uint64 { // Murmur3's fmix64
	h ^= h >> 33
	h *= 0xff51afd7ed558ccd
	h ^= h >> 33
	h *= 0xc4ceb9fe1a85ec53
	return h ^ h>>33
}

// A bloom filter is a bit array followed by one byte giving the probe count.
// Probes use double hashing (Kirsch and Mitzenmacher, 2006).

func buildBloom(hashes []uint64, bitsPerKey int) []byte {
	k := max(1, min(30, bitsPerKey*69/100)) // k = ln2 * bits/key
	nbits := max(64, len(hashes)*bitsPerKey)
	filter := make([]byte, (nbits+7)/8+1)
	bits := filter[:len(filter)-1]
	filter[len(bits)] = byte(k)
	n := uint64(len(bits) * 8)
	for _, h := range hashes {
		delta := h>>33 | 1
		for i := 0; i < k; i++ {
			p := h % n
			bits[p/8] |= 1 << (p % 8)
			h += delta
		}
	}
	return filter
}

func bloomMayContain(filter []byte, h uint64) bool {
	if len(filter) < 2 {
		return true
	}
	bits, k := filter[:len(filter)-1], int(filter[len(filter)-1])
	n := uint64(len(bits) * 8)
	delta := h>>33 | 1
	for i := 0; i < k; i++ {
		p := h % n
		if bits[p/8]&(1<<(p%8)) == 0 {
			return false
		}
		h += delta
	}
	return true
}
