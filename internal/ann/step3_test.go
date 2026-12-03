package ann

import (
	"encoding/binary"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"testing"
)

func TestSearchFilteredBitset(t *testing.T) {
	g, err := New(8, 16, 100)
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()
	rng := rand.New(rand.NewSource(7))
	const n = 500
	vecs := make([][]float32, n)
	allow := make([]uint64, (n>>6)+2)
	for i := 1; i <= n; i++ {
		v := make([]float32, 8)
		for d := range v {
			v[d] = rng.Float32()
		}
		vecs[i-1] = v
		if err := g.Add(uint64(i), v); err != nil {
			t.Fatal(err)
		}
		if i%10 == 0 { // 10% selective filter (50 allowed labels)
			allow[uint64(i)>>6] |= 1 << (uint64(i) & 63)
		}
	}
	ids, _, err := g.SearchFiltered(vecs[9], 10, 40, allow)
	if err != nil {
		t.Fatal(err)
	}
	if len(ids) != 10 {
		t.Fatalf("expected 10 filtered hits, got %d", len(ids))
	}
	foundExact := false
	for _, id := range ids {
		if id%10 != 0 {
			t.Fatalf("returned disallowed label %d", id)
		}
		if id == 10 {
			foundExact = true
		}
	}
	if !foundExact {
		t.Fatal("exact matching label 10 missing from filtered results")
	}

	// Empty bitset must return zero hits without error.
	emptyIDs, _, err := g.SearchFiltered(vecs[0], 5, 16, []uint64{})
	if err != nil || len(emptyIDs) != 0 {
		t.Fatalf("expected 0 hits for empty bitset, got %v err=%v", emptyIDs, err)
	}
}

func TestMetricsIPAndCosineAndExportImport(t *testing.T) {
	if _, err := NewWithMetric(4, 8, 32, "unknown"); err == nil {
		t.Fatal("expected error for unknown metric")
	}
	for _, metric := range []string{MetricL2, MetricIP, MetricCosine} {
		t.Run(metric, func(t *testing.T) {
			g, err := NewWithMetric(4, 8, 32, metric)
			if err != nil {
				t.Fatal(err)
			}
			defer g.Close()
			vecs := [][]float32{
				{1, 0, 0, 0},
				{0, 1, 0, 0},
				{0, 0, 1, 0},
				{0.9, 0.1, 0, 0},
			}
			for i, v := range vecs {
				if metric == MetricCosine {
					var norm float32
					for _, x := range v {
						norm += x * x
					}
					inv := float32(1.0 / math.Sqrt(float64(norm)))
					for j := range v {
						v[j] *= inv
					}
				}
				if err := g.Add(uint64(i+1), v); err != nil {
					t.Fatal(err)
				}
			}
			ids, _, err := g.Search(vecs[0], 2, 16)
			if err != nil || len(ids) != 2 {
				t.Fatalf("search failed: ids=%v err=%v", ids, err)
			}
			// Top-2 closest to [1,0,0,0] must be label 1 and label 4.
			has1, has4 := false, false
			for _, id := range ids {
				if id == 1 {
					has1 = true
				}
				if id == 4 {
					has4 = true
				}
			}
			if !has1 || !has4 {
				t.Fatalf("unexpected top-2 for %s: %v", metric, ids)
			}
			raw, err := g.Export()
			if err != nil {
				t.Fatal(err)
			}
			g2, err := NewWithMetric(4, 8, 32, metric)
			if err != nil {
				t.Fatal(err)
			}
			defer g2.Close()
			if err := g2.Import(raw); err != nil {
				t.Fatal(err)
			}
			ids2, _, err := g2.Search(vecs[0], 2, 16)
			if err != nil || len(ids2) != 2 {
				t.Fatalf("restored search failed: %v %v", ids2, err)
			}
		})
	}
}

func TestPatchOverflowRejection(t *testing.T) {
	// Craft a malicious patch header with huge upper (1<<60) that would overflow level*upper.
	var buf []byte
	putU32 := func(v uint32) {
		var b [4]byte
		binary.LittleEndian.PutUint32(b[:], v)
		buf = append(buf, b[:]...)
	}
	putU64 := func(v uint64) {
		var b [8]byte
		binary.LittleEndian.PutUint64(b[:], v)
		buf = append(buf, b[:]...)
	}
	putStr := func(s string) {
		putU64(uint64(len(s)))
		buf = append(buf, s...)
	}
	putMeta := func(upper uint64) {
		putU64(1)     // count
		putU64(1)     // max
		putU64(64)    // stride
		putU64(upper) // upper (maliciously huge)
		putU32(0)     // maxLevel
		putU32(0)     // entry
		putStr("rng") // random
	}
	buf = append(buf, "hnsw-patch-v1"...)
	putMeta(1 << 60) // before
	putMeta(1 << 60) // after
	putU64(0)        // changed count
	putU64(0)        // added count

	if _, err := PatchLinks(buf); err == nil {
		t.Fatal("PatchLinks accepted oversized upper")
	}
	if _, err := CompactPatch(buf, 4); err == nil {
		t.Fatal("CompactPatch accepted oversized upper")
	}
}

func TestOpenMmapReadOnlyAndFiltered(t *testing.T) {
	dir := t.TempDir()
	for _, metric := range []string{MetricL2, MetricIP} {
		t.Run(metric, func(t *testing.T) {
			g, err := NewWithMetric(8, 16, 100, metric)
			if err != nil {
				t.Fatal(err)
			}
			defer g.Close()
			rng := rand.New(rand.NewSource(17))
			const n = 300
			vecs := make([][]float32, n)
			allow := make([]uint64, (n>>6)+2)
			for i := 1; i <= n; i++ {
				v := make([]float32, 8)
				for d := range v {
					v[d] = rng.Float32()
				}
				vecs[i-1] = v
				if err := g.Add(uint64(i), v); err != nil {
					t.Fatal(err)
				}
				if i%5 == 0 {
					allow[uint64(i)>>6] |= 1 << (uint64(i) & 63)
				}
			}
			raw, err := g.Export()
			if err != nil {
				t.Fatal(err)
			}
			// Embed graph at a 128-byte aligned offset with trailing footer bytes, just like .vseg.
			const headerPad = 128
			const footerPad = 40
			blob := make([]byte, headerPad+len(raw)+footerPad)
			copy(blob[headerPad:], raw)
			path := filepath.Join(dir, metric+".vseg")
			if err := os.WriteFile(path, blob, 0o600); err != nil {
				t.Fatal(err)
			}
			mm, err := OpenMmap(path, headerPad, uint64(len(raw)), 8, metric)
			if err != nil {
				t.Fatal(err)
			}
			defer mm.Close()

			// Mutations must be rejected on read-only mmap graph.
			if err := mm.Add(999, vecs[0]); err == nil {
				t.Fatal("Add succeeded on read-only mmap graph")
			}
			if err := mm.BeginPatch(); err == nil {
				t.Fatal("BeginPatch succeeded on read-only mmap graph")
			}

			// Vector lookup and filtered search must match the original graph.
			gotVec, err := mm.Vector(10)
			if err != nil {
				t.Fatal(err)
			}
			for d := range gotVec {
				if gotVec[d] != vecs[9][d] {
					t.Fatalf("mmap Vector mismatch at %d: %v vs %v", d, gotVec[d], vecs[9][d])
				}
			}
			ids, _, err := mm.SearchFiltered(vecs[4], 10, 40, allow)
			if err != nil || len(ids) != 10 {
				t.Fatalf("mmap SearchFiltered failed: len=%d err=%v", len(ids), err)
			}
			for _, id := range ids {
				if id%5 != 0 {
					t.Fatalf("mmap SearchFiltered returned disallowed label %d", id)
				}
			}
		})
	}
}
