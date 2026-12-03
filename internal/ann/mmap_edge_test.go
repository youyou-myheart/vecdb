package ann

import (
	"encoding/binary"
	"math/rand"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

func TestOpenMmapEmptyGraph(t *testing.T) {
	g, err := NewWithMetric(8, 16, 64, MetricL2)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := g.Export()
	g.Close()
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "empty.bin")
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	mm, err := OpenMmap(path, 0, uint64(len(raw)), 8, MetricL2)
	if err != nil {
		t.Fatalf("OpenMmap empty graph failed: %v", err)
	}
	defer mm.Close()
	ids, _, err := mm.Search(make([]float32, 8), 5, 16)
	if err != nil || len(ids) != 0 {
		t.Fatalf("expected 0 hits on empty mmap graph, got ids=%v err=%v", ids, err)
	}
}

func TestOpenMmapCorruptGraphRejection(t *testing.T) {
	g, err := NewWithMetric(4, 8, 32, MetricL2)
	if err != nil {
		t.Fatal(err)
	}
	rng := rand.New(rand.NewSource(11))
	for i := 1; i <= 40; i++ {
		v := []float32{rng.Float32(), rng.Float32(), rng.Float32(), rng.Float32()}
		if err := g.Add(uint64(i), v); err != nil {
			t.Fatal(err)
		}
	}
	raw, err := g.Export()
	g.Close()
	if err != nil {
		t.Fatal(err)
	}

	dir := t.TempDir()
	cases := map[string]func([]byte) []byte{
		"truncated-header": func(b []byte) []byte { return b[:64] },
		"trailing-bytes":   func(b []byte) []byte { return append(append([]byte(nil), b...), 0x00) },
		"bad-entry-point": func(b []byte) []byte {
			c := append([]byte(nil), b...)
			binary.LittleEndian.PutUint32(c[52:56], 999999)
			return c
		},
		"bad-level0-nlinks": func(b []byte) []byte {
			c := append([]byte(nil), b...)
			binary.LittleEndian.PutUint32(c[96:100], 9999)
			return c
		},
		"bad-level0-neighbor": func(b []byte) []byte {
			c := append([]byte(nil), b...)
			binary.LittleEndian.PutUint32(c[96:100], 1)
			binary.LittleEndian.PutUint32(c[100:104], 50000)
			return c
		},
		"bad-header-M": func(b []byte) []byte {
			c := append([]byte(nil), b...)
			binary.LittleEndian.PutUint64(c[72:80], 1)
			return c
		},
	}

	for name, mut := range cases {
		t.Run(name, func(t *testing.T) {
			p := filepath.Join(dir, name+".bin")
			data := mut(raw)
			if err := os.WriteFile(p, data, 0o600); err != nil {
				t.Fatal(err)
			}
			if mm, err := OpenMmap(p, 0, uint64(len(data)), 4, MetricL2); err == nil {
				mm.Close()
				t.Fatalf("OpenMmap accepted corrupted graph %s", name)
			}
		})
	}

	// Out-of-bounds offset/length must fail cleanly.
	p := filepath.Join(dir, "good.bin")
	if err := os.WriteFile(p, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenMmap(p, uint64(len(raw))+1, 10, 4, MetricL2); err == nil {
		t.Fatal("accepted out-of-bounds offset")
	}
	if _, err := OpenMmap(p, 0, uint64(len(raw))+1, 4, MetricL2); err == nil {
		t.Fatal("accepted out-of-bounds length")
	}
}

func TestOpenMmapConcurrentReads(t *testing.T) {
	g, err := NewWithMetric(16, 16, 100, MetricL2)
	if err != nil {
		t.Fatal(err)
	}
	rng := rand.New(rand.NewSource(91))
	const n = 500
	vecs := make([][]float32, n)
	allow := make([]uint64, (n>>6)+2)
	for i := 1; i <= n; i++ {
		v := make([]float32, 16)
		for d := range v {
			v[d] = rng.Float32()
		}
		vecs[i-1] = v
		if err := g.Add(uint64(i), v); err != nil {
			t.Fatal(err)
		}
		if i%2 == 0 {
			allow[uint64(i)>>6] |= 1 << (uint64(i) & 63)
		}
	}
	raw, err := g.Export()
	g.Close()
	if err != nil {
		t.Fatal(err)
	}
	p := filepath.Join(t.TempDir(), "conc.bin")
	if err := os.WriteFile(p, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	mm, err := OpenMmap(p, 0, uint64(len(raw)), 16, MetricL2)
	if err != nil {
		t.Fatal(err)
	}
	defer mm.Close()

	var wg sync.WaitGroup
	errCh := make(chan error, 16)
	for worker := 0; worker < 16; worker++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for iter := 0; iter < 50; iter++ {
				q := vecs[(w*31+iter)%n]
				ids, _, err := mm.SearchFiltered(q, 10, 40, allow)
				if err != nil {
					errCh <- err
					return
				}
				if len(ids) != 10 {
					errCh <- os.ErrInvalid
					return
				}
				if _, err := mm.Vector(ids[0]); err != nil {
					errCh <- err
					return
				}
			}
		}(worker)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent mmap read error: %v", err)
	}
}
