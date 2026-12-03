package vector

import (
	"errors"
	"time"
)

type mutationLogEntry struct {
	RequestID     string           `json:"request_id"`
	Digest        string           `json:"digest"`
	Record        Record           `json:"record"`
	PreviousIndex IndexPartitionID `json:"previous_index,omitempty"`
}

// A single atomic KV value contains the complete accepted decision for its
// batch. Replaying a contiguous prefix needs no volatile writer state.
type mutationLogBatch struct {
	Number  uint64             `json:"number"`
	WALOnly bool               `json:"wal_only,omitempty"`
	First   uint64             `json:"first"`
	Entries []mutationLogEntry `json:"entries"`
}

func (b mutationLogBatch) last() uint64 { return b.First + uint64(len(b.Entries)) - 1 }

// The partition owner retains revisions and receipts in memory across appends.
type mutationBatchState struct {
	// Raw writers keep only unconfirmed decisions in the maps below.
	// Confirmed decisions already live in the shared WAL history.
	confirmed     *rawShardHistory
	routing       *ClusterRouting
	latestRecords map[string]Record
	lastCluster   map[string]IndexPartitionID
	records       map[string]uint64
	receipts      map[string]receipt
	number        uint64
	end           uint64
}

func (w *mutationBatchState) previousCluster(id string) (IndexPartitionID, error) {
	if w.routing == nil {
		return "", nil
	}
	if w.lastCluster != nil {
		if idx, ok := w.lastCluster[id]; ok {
			return idx, nil
		}
	}
	if w.latestRecords != nil {
		if prev, ok := w.latestRecords[id]; ok && !prev.Deleted && len(prev.Vector) > 0 {
			return w.routing.target(prev.Vector), nil
		}
	}
	if w.confirmed != nil {
		snap := rawShardSnapshot{history: w.confirmed, end: w.confirmed.end()}
		prev, ok, err := snap.record(id)
		if err != nil {
			return "", err
		}
		if ok && !prev.Deleted && len(prev.Vector) > 0 {
			return w.routing.target(prev.Vector), nil
		}
	}
	return "", nil
}

// The drainer prepares operations in queue order. Projected revisions let the
// following slots prepare independently while earlier slots write to disk.
// A failed slot retires this projection and all unacknowledged successors.
func (w *mutationBatchState) prepare(requests []*mutationRequest) ([]mutationResult, mutationLogBatch, error) {
	results := make([]mutationResult, len(requests))
	var batch mutationLogBatch
	for i, request := range requests {
		q := request.preparedMutation
		previous, ok := w.receipts[q.mutation.RequestID]
		if !ok && w.confirmed != nil {
			var err error
			previous, ok, err = w.confirmed.receipt(q.mutation.RequestID)
			if err != nil {
				return nil, mutationLogBatch{}, err
			}
		}
		if ok {
			if previous.Digest != q.digest {
				results[i].err = ErrConflict
			} else {
				results[i].record = previous.Record
			}
			continue
		}
		revision := w.records[q.id]
		if revision == 0 && w.confirmed != nil {
			revision = w.confirmed.revision(q.id)
		}
		record, err := q.nextRecord(revision)
		if errors.Is(err, ErrConflict) {
			results[i].err = err
			continue
		}
		if err != nil {
			return nil, mutationLogBatch{}, err
		}
		var prevIndex IndexPartitionID
		if w.routing != nil {
			if w.lastCluster == nil {
				w.lastCluster = make(map[string]IndexPartitionID)
			}
			if !record.Deleted && revision > 0 {
				oldIdx, err := w.previousCluster(q.id)
				if err != nil {
					return nil, mutationLogBatch{}, err
				}
				newIdx := w.routing.target(record.Vector)
				if oldIdx != "" && oldIdx != newIdx {
					prevIndex = oldIdx
				}
				w.lastCluster[q.id] = newIdx
			} else if !record.Deleted {
				w.lastCluster[q.id] = w.routing.target(record.Vector)
			} else {
				w.lastCluster[q.id] = ""
			}
		}
		if w.end == ^uint64(0) || w.number == ^uint64(0) {
			return nil, mutationLogBatch{}, errors.New("data log sequence exhausted")
		}
		if len(batch.Entries) == 0 {
			batch.Number, batch.First = w.number+1, w.end+1
		}
		w.end++
		w.records[q.id] = record.Revision
		w.receipts[q.mutation.RequestID] = receipt{Digest: q.digest, Record: record, CreatedMS: time.Now().UnixMilli()}
		batch.Entries = append(batch.Entries, mutationLogEntry{RequestID: q.mutation.RequestID, Digest: q.digest, Record: record, PreviousIndex: prevIndex})
		results[i].record = record
	}
	if batch.Number != 0 {
		w.number = batch.Number
	}
	return results, batch, nil
}

// PruneReceipts evicts expired in-memory idempotency receipts older than ttl
// so the writer's receipt map stays strictly memory-bounded.
func (w *mutationBatchState) PruneReceipts(nowMS int64, ttl time.Duration) int {
	if ttl <= 0 || len(w.receipts) == 0 {
		return 0
	}
	cutoff := nowMS - ttl.Milliseconds()
	removed := 0
	for reqID, ack := range w.receipts {
		if ack.CreatedMS > 0 && ack.CreatedMS <= cutoff {
			delete(w.receipts, reqID)
			removed++
		}
	}
	return removed
}
