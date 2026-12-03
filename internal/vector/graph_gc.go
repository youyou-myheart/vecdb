package vector

import (
	"context"
	"errors"
	"slices"
)

// Deletion is bounded, snapshot-certified and serialized against consumer lease
// acquisition and leader replacement. Objects are retired in the SAME commit.
func (j graphJournal) Prune(ctx context.Context, r *Repository, limit int) (GraphPosition, error) {
	if limit < 1 || limit > LogBatchSize {
		return GraphPosition{}, ErrInvalidSubscription
	}
	tx, e := r.begin()
	if e != nil {
		return GraphPosition{}, e
	}
	defer tx.Rollback()
	if e = j.c.ReplicaFence(j.id, j.owner)(ctx, tx); e != nil {
		return GraphPosition{}, e
	}
	h, e := j.headIn(ctx, tx)
	if e != nil {
		return h.Floor, e
	}
	if h.Checkpoint == nil {
		return h.Floor, nil
	}
	end := h.CheckpointPosition.Sequence
	if end > h.Visible.Sequence || end < h.Floor.Sequence {
		return h.Floor, errors.New("invalid graph checkpoint retention")
	}
	end, e = r.retainConsumers(ctx, tx, "graph", end)
	if e != nil {
		return h.Floor, e
	}
	if end < h.Floor.Sequence {
		return h.Floor, errors.New("consumer below graph floor")
	}
	if end-h.Floor.Sequence > uint64(limit) {
		end = h.Floor.Sequence + uint64(limit)
	}
	pos := h.Floor
	var rawDelete [][]byte
	for n := pos.Sequence; n < end; {
		n++
		var entry GraphEntry
		if e = j.readEntryIn(ctx, tx, h, n, &entry, false); e != nil {
			return h.Floor, e
		}
		if entry.Previous != pos || entry.Position.Sequence != n || entryHash(entry) != entry.Position.Hash {
			return h.Floor, errors.New("graph GC chain mismatch")
		}
		if e = j.retireObject(ctx, tx, r, entry.Object); e != nil {
			return h.Floor, e
		}
		if stream, raw := j.rawStreamAt(h, n); raw {
			rawDelete = append(rawDelete, stream.Key(n))
		} else {
			if e = tx.Delete(j.stream().Key(n)); e != nil {
				return h.Floor, e
			}
		}
		if p := entry.Payload; p != nil {
			if !p.validSize() {
				return h.Floor, errors.New("invalid GC payload descriptor")
			}
			for chunk := 0; chunk < p.Chunks; chunk++ {
				if e = tx.Delete(j.payloadKey(n, chunk)); e != nil {
					return h.Floor, e
				}
			}
		}
		h.FloorSources = entry.Sources
		pos = entry.Position
	}
	if pos.Sequence == h.CheckpointPosition.Sequence && pos != h.CheckpointPosition {
		return h.Floor, errors.New("checkpoint hash differs from compacted prefix")
	}
	if pos == h.Floor {
		return pos, nil
	}
	h.Floor = pos
	h.RawSealed = slices.DeleteFunc(h.RawSealed, func(run graphRawRun) bool {
		if run.Through <= pos.Sequence {
			rawDelete = append(rawDelete, j.rawFenceKey(run.ID))
			return true
		}
		return false
	})
	if e = putJSON(tx, j.key("head"), h); e != nil {
		return pos, e
	}
	if e = tx.Commit(ctx); e != nil {
		return h.Floor, e
	}
	// Delete pruned RawKV graph entries and sealed-run fence keys only after
	// the new Floor has durably committed in TxnKV.
	if len(rawDelete) > 0 && j.c.rawGraph != nil {
		if err := j.c.rawGraph.BatchDelete(ctx, rawDelete); err != nil {
			return pos, err
		}
	}
	return pos, nil
}
