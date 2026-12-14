package chunker

import (
	"bytes"
	"crypto/sha256"
	"math/rand/v2"
	"testing"
)

func randBytes(n int, seed uint64) []byte {
	r := rand.New(rand.NewPCG(seed, seed))
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(r.Uint32())
	}
	return b
}

func TestSplitRoundTripAndBounds(t *testing.T) {
	for _, n := range []int{0, 1, MinSize, MinSize + 1, MaxSize, 3 << 20} {
		data := randBytes(n, uint64(n))
		chunks := Split(data)
		if !bytes.Equal(bytes.Join(chunks, nil), data) {
			t.Fatalf("n=%d: chunks do not reassemble to the input", n)
		}
		for i, c := range chunks {
			if len(c) > MaxSize || (i < len(chunks)-1 && len(c) < MinSize) {
				t.Fatalf("n=%d: chunk %d has size %d", n, i, len(c))
			}
		}
	}
}

func TestAverageNearTarget(t *testing.T) {
	chunks := Split(randBytes(8<<20, 7))
	avg := (8 << 20) / len(chunks)
	if avg < AvgSize/2 || avg > AvgSize*2 {
		t.Fatalf("average chunk %d B, target %d B", avg, AvgSize)
	}
	t.Logf("%d chunks, average %d B", len(chunks), avg)
}

func TestLowEntropyInputStillTerminates(t *testing.T) {
	// All zeros: the gear hash settles to a constant, so cuts come from the MaxSize cap.
	chunks := Split(make([]byte, 1<<20))
	if len(chunks) < 16 || len(bytes.Join(chunks, nil)) != 1<<20 {
		t.Fatalf("got %d chunks", len(chunks))
	}
}

// The point of CDC: inserting bytes near the start only changes the chunks around
// the edit. Fixed-size blocking would change every block after it.
func TestShiftResilience(t *testing.T) {
	orig := randBytes(2<<20, 42)
	edited := append(append(append([]byte{}, orig[:1000]...), []byte("INSERTED")...), orig[1000:]...)

	set := func(cs [][]byte) map[[32]byte]bool {
		m := map[[32]byte]bool{}
		for _, c := range cs {
			m[sha256.Sum256(c)] = true
		}
		return m
	}
	shared := func(a, b [][]byte) float64 {
		sa, n := set(a), 0
		for h := range set(b) {
			if sa[h] {
				n++
			}
		}
		return float64(n) / float64(len(set(b)))
	}
	fixed := func(b []byte) (out [][]byte) {
		for len(b) > 0 {
			n := min(AvgSize, len(b))
			out, b = append(out, b[:n]), b[n:]
		}
		return
	}
	cdc := shared(Split(orig), Split(edited))
	fix := shared(fixed(orig), fixed(edited))
	t.Logf("chunks reused after an 8-byte insert: FastCDC %.1f%%, fixed-size %.1f%%", cdc*100, fix*100)
	if cdc < 0.95 {
		t.Fatalf("FastCDC reused only %.1f%%", cdc*100)
	}
	if fix > 0.05 {
		t.Fatalf("fixed-size baseline unexpectedly reused %.1f%%", fix*100)
	}
}

func BenchmarkSplit(b *testing.B) {
	data := randBytes(16<<20, 1)
	b.SetBytes(int64(len(data)))
	for i := 0; i < b.N; i++ {
		Split(data)
	}
}
