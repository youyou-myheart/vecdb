package vector

import (
	"errors"
	"runtime"
	"sort"
	"time"
)

type growingEntry struct {
	record Record
	vec32  []float32
}

// EnableGrowingFlat activates a fast flat float32 write buffer for Apply()
// paired with a background async HNSW seal worker. Incoming writes become
// immediately searchable via exact flat scan merged with HNSW, eliminating
// WAL-to-ANN visibility lag during high-throughput write bursts.
func (i *HNSWIndex) EnableGrowingFlat(sealBatchSize int) {
	if sealBatchSize <= 0 {
		sealBatchSize = 64
	}
	i.mu.Lock()
	if i.growingFlat {
		i.mu.Unlock()
		return
	}
	i.growingFlat = true
	i.sealBatchSize = sealBatchSize
	i.growing = make(map[string]growingEntry)
	i.sealCh = make(chan struct{}, 1)
	i.sealStop = make(chan struct{})
	i.sealWG.Add(1)
	stop := i.sealStop
	ch := i.sealCh
	go i.sealLoop(ch, stop)
	i.mu.Unlock()
}

// StopGrowingSeal stops the background async seal worker cleanly.
func (i *HNSWIndex) StopGrowingSeal() {
	i.mu.Lock()
	stop := i.sealStop
	i.sealStop = nil
	i.mu.Unlock()
	if stop != nil {
		close(stop)
		i.sealWG.Wait()
	}
}

func (i *HNSWIndex) wakeSeal() {
	if i.sealCh == nil {
		return
	}
	select {
	case i.sealCh <- struct{}{}:
	default:
	}
}

func (i *HNSWIndex) sealLoop(ch <-chan struct{}, stop <-chan struct{}) {
	defer i.sealWG.Done()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			return
		case <-ch:
		case <-ticker.C:
		}
		for {
			select {
			case <-stop:
				return
			default:
			}
			sealed, err := i.sealBatchOnce(i.sealBatchSize)
			if err != nil || sealed == 0 {
				break
			}
			// Yield briefly so online write/search traffic and FStore IO are never CPU-starved.
			runtime.Gosched()
			pace := time.NewTimer(2 * time.Millisecond)
			select {
			case <-stop:
				pace.Stop()
				return
			case <-pace.C:
			}
		}
	}
}

func (i *HNSWIndex) sealBatchOnce(limit int) (int, error) {
	if limit <= 0 {
		limit = 64
	}
	i.mu.Lock()
	defer i.mu.Unlock()
	if i.poison != nil || len(i.growing) == 0 {
		return 0, i.poison
	}
	ids := make([]string, 0, min(limit, len(i.growing)))
	for id := range i.growing {
		ids = append(ids, id)
		if len(ids) >= limit {
			break
		}
	}
	sort.Strings(ids)
	if uint64(len(ids)) > ^uint64(0)-i.next {
		return 0, errors.New("node IDs exhausted")
	}
	sealed := 0
	for _, id := range ids {
		entry, ok := i.growing[id]
		if !ok {
			continue
		}
		cur := i.records[id]
		if cur.Deleted || cur.Revision != entry.record.Revision {
			delete(i.growing, id)
			continue
		}
		i.next++
		if err := i.graph.Add(i.next, entry.vec32); err != nil {
			return sealed, err
		}
		i.nodes[i.next] = nodeVersion{ID: id, Revision: entry.record.Revision}
		i.setLiveLabelLocked(id, i.next)
		if i.config.Quantization == QuantSQ8 {
			i.sq8[id] = quantizeSQ8Float32(entry.vec32)
		} else if i.config.Quantization == QuantBQ {
			i.bq[id] = quantizeBQFloat32(entry.vec32)
		}
		i.records[id] = i.storeRecord(entry.record)
		delete(i.growing, id)
		sealed++
	}
	return sealed, nil
}

// FlushGrowing synchronously drains all pending growing-flat records into the
// sealed HNSW graph. Used prior to ExportState/Rebuild so graph snapshots are complete.
func (i *HNSWIndex) FlushGrowing() error {
	for {
		sealed, err := i.sealBatchOnce(512)
		if err != nil {
			return err
		}
		if sealed == 0 {
			return nil
		}
	}
}

func (i *HNSWIndex) applyGrowingLocked(batch []Record) error {
	if i.poison != nil {
		return i.poison
	}
	latest := make(map[string]Record, len(batch))
	for _, r := range batch {
		if r.Revision > i.records[r.ID].Revision && r.Revision > latest[r.ID].Revision {
			latest[r.ID] = r
		}
	}
	if len(latest) == 0 {
		return nil
	}
	for id, r := range latest {
		old := i.records[id]
		// Clear any older sealed HNSW graph label so searches never return stale versions.
		i.clearLiveLabelLocked(id)
		if i.sq8 != nil {
			delete(i.sq8, id)
		}
		if i.bq != nil {
			delete(i.bq, id)
		}
		if !r.Deleted {
			v32 := graphFloat32Vector(i.config.Metric, r.Vector)
			i.growing[id] = growingEntry{
				record: cloneRecord(r),
				vec32:  v32,
			}
		} else {
			delete(i.growing, id)
		}
		i.postings.remove(old)
		if i.bm25 != nil {
			i.bm25.remove(id)
		}
		if old.Revision != 0 && !old.Deleted {
			i.live--
		}
		if !r.Deleted {
			i.live++
		}
		i.postings.add(r)
		if i.bm25 != nil {
			i.bm25.add(r)
		}
		i.records[id] = i.storeRecord(r)
		if i.rebuildDelta != nil {
			i.rebuildDelta[id] = cloneRecord(r)
		}
		i.epoch++
	}
	i.wakeSeal()
	return nil
}

func (i *HNSWIndex) searchGrowingLocked(query []float32, allowed map[string]struct{}, k int, best *topK) int {
	if len(i.growing) == 0 {
		return 0
	}
	comps := 0
	metric := i.config.Metric
	if allowed != nil && len(allowed) < len(i.growing) {
		for id := range allowed {
			entry, ok := i.growing[id]
			if !ok {
				continue
			}
			comps++
			d := f32Distance(metric, query, entry.vec32)
			best.offer(candidate{id: id, revision: entry.record.Revision, distance: d}, k)
		}
		return comps
	}
	for id, entry := range i.growing {
		if allowed != nil {
			if _, ok := allowed[id]; !ok {
				continue
			}
		}
		comps++
		d := f32Distance(metric, query, entry.vec32)
		best.offer(candidate{id: id, revision: entry.record.Revision, distance: d}, k)
	}
	return comps
}
