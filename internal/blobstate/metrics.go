package blobstate

import "sort"

// DomainStats is a point-in-time observability snapshot of one active blobstate domain.
type DomainStats struct {
	Domain           string `json:"domain"`
	Revision         uint64 `json:"revision"`
	Keys             int    `json:"keys"`
	Receipts         int    `json:"receipts"`
	SegmentBytes     uint64 `json:"segment_bytes"`
	SinceSnapshot    uint64 `json:"since_snapshot"`
	Appends          uint64 `json:"appends"`
	AppendErrors     uint64 `json:"append_errors"`
	AppendBytes      uint64 `json:"append_bytes"`
	AppendDurationNS uint64 `json:"append_duration_ns"`
	Rotations        uint64 `json:"rotations"`
	Checkpoints      uint64 `json:"checkpoints"`
	Checkpointing    bool   `json:"checkpointing"`
	Poisoned         bool   `json:"poisoned"`
}

// Stats returns a sorted snapshot of every currently hosted blobstate domain.
func (n *Node) Stats() []DomainStats {
	if n == nil {
		return nil
	}
	n.mu.Lock()
	slots := make([]*slot, 0, len(n.slots))
	for _, s := range n.slots {
		slots = append(slots, s)
	}
	n.mu.Unlock()

	out := make([]DomainStats, 0, len(slots))
	for _, s := range slots {
		s.mu.RLock()
		e := s.engine
		s.mu.RUnlock()
		if e == nil {
			continue
		}
		e.mu.RLock()
		st := DomainStats{
			Domain:           e.domain,
			Revision:         e.version,
			Keys:             e.state.Len(),
			Receipts:         e.receipts.Len(),
			SegmentBytes:     e.bytes,
			SinceSnapshot:    e.sinceSnapshot,
			Appends:          e.appends.Load(),
			AppendErrors:     e.appendErrors.Load(),
			AppendBytes:      e.appendBytes.Load(),
			AppendDurationNS: e.appendDurationNS.Load(),
			Rotations:        e.rotations.Load(),
			Checkpoints:      e.checkpoints.Load(),
			Checkpointing:    e.checkpointing,
			Poisoned:         e.poisoned.Load(),
		}
		e.mu.RUnlock()
		out = append(out, st)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Domain < out[j].Domain })
	return out
}
