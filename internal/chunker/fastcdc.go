// Package chunker implements FastCDC content-defined chunking
// (Xia et al., "FastCDC: a Fast and Efficient Content-Defined Chunking Approach
// for Data Deduplication", USENIX ATC 2016).
//
// Why not fixed-size blocks? If one byte is inserted near the start of a file,
// every fixed 8 KiB block after it shifts and changes hash, so nothing dedups.
// CDC instead cuts where a rolling hash of the *content* matches a pattern, so the
// cut points move with the data and all chunks after the edit are reused.
//
// The three FastCDC ideas used here:
//  1. Gear hash: fp = (fp << 1) + Gear[byte] is one shift + one add per byte.
//  2. Cut-point skipping: no hashing inside the first MinSize bytes of a chunk.
//  3. Normalized chunking: a stricter mask (more bits) before AvgSize and a looser
//     one after it, which pulls chunk sizes towards the average.
package chunker

const (
	MinSize = 2 << 10  // 2 KiB
	AvgSize = 8 << 10  // 8 KiB
	MaxSize = 64 << 10 // 64 KiB

	avgBits = 13 // log2(AvgSize)
)

// Masks test the high bits of the fingerprint, which mix the most input bytes.
var (
	maskS = topBits(avgBits + 2) // harder to match: used before AvgSize
	maskL = topBits(avgBits - 2) // easier to match: used after AvgSize
	Gear  = gearTable()
)

func topBits(n uint) uint64 { return ((uint64(1) << n) - 1) << (64 - n) }

// gearTable fills 256 pseudo-random 64-bit values with SplitMix64 from a fixed seed.
// The table must never change: chunk boundaries (and so dedup across existing
// backups) depend on it.
func gearTable() [256]uint64 {
	var t [256]uint64
	x := uint64(0x636b7074) // "ckpt"
	for i := range t {
		x += 0x9e3779b97f4a7c15
		z := x
		z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
		z = (z ^ (z >> 27)) * 0x94d049bb133111eb
		t[i] = z ^ (z >> 31)
	}
	return t
}

// Cut returns the length of the first chunk of src.
func Cut(src []byte) int {
	n := len(src)
	if n <= MinSize {
		return n
	}
	if n > MaxSize {
		n = MaxSize
	}
	normal := min(AvgSize, n)
	var fp uint64
	i := MinSize
	for ; i < normal; i++ {
		fp = (fp << 1) + Gear[src[i]]
		if fp&maskS == 0 {
			return i + 1
		}
	}
	for ; i < n; i++ {
		fp = (fp << 1) + Gear[src[i]]
		if fp&maskL == 0 {
			return i + 1
		}
	}
	return n
}

// Split cuts data into content-defined chunks. The chunks are sub-slices of data.
func Split(data []byte) [][]byte {
	var out [][]byte
	for len(data) > 0 {
		n := Cut(data)
		out = append(out, data[:n])
		data = data[n:]
	}
	return out
}
