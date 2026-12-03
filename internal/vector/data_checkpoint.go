package vector

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	tikverr "github.com/tikv/client-go/v2/error"
)

const (
	DataCheckpointFormat = "vecdb-data-checkpoint-v1"
	DefaultReceiptTTL    = 24 * time.Hour
	receiptBucketMillis  = int64(time.Hour / time.Millisecond)
)

// DataRecordMeta stores the compact, vector-free per-record state required by a
// Data Partition owner for monotonic revision assignment and cross-cluster move
// tracking without replaying the entire historical WAL on restart.
type DataRecordMeta struct {
	Revision    uint64           `json:"revision"`
	Deleted     bool             `json:"deleted,omitempty"`
	LastCluster IndexPartitionID `json:"last_cluster,omitempty"`
}

// DataCheckpoint is a compact metadata checkpoint for a single Data Partition.
type DataCheckpoint struct {
	Format        string                    `json:"format"`
	CheckpointLSN uint64                    `json:"checkpoint_lsn"`
	BatchNumber   uint64                    `json:"batch_number"`
	CreatedMS     int64                     `json:"created_ms"`
	Records       map[string]DataRecordMeta `json:"records"`
}

// WALCompactionReport summarizes a bounded WAL truncation + receipt GC pass.
type WALCompactionReport struct {
	SafeLSN         uint64 `json:"safe_lsn"`
	DeletedBatches  int    `json:"deleted_batches"`
	NewFloor        uint64 `json:"new_floor"`
	DeletedReceipts int    `json:"deleted_receipts"`
}

func dataCheckpointKey(prefix string) []byte {
	return []byte(prefix + "data-checkpoint")
}

func receiptTTLPrefix(prefix string) string {
	return prefix + "request_ttl/"
}

func receiptTTLBucket(ms int64) int64 {
	if ms < 0 {
		return 0
	}
	return ms / receiptBucketMillis
}

func receiptTTLKey(prefix string, bucket int64, requestID string) []byte {
	return []byte(fmt.Sprintf("%s%012d/%s", receiptTTLPrefix(prefix), bucket, hex.EncodeToString([]byte(requestID))))
}

// LoadDataCheckpoint loads the latest compact DataCheckpoint if present.
func LoadDataCheckpoint(ctx context.Context, tx transactionAPI, prefix string) (*DataCheckpoint, error) {
	raw, err := tx.Get(ctx, dataCheckpointKey(prefix))
	if tikverr.IsErrNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var cp DataCheckpoint
	if err := json.Unmarshal(raw, &cp); err != nil {
		return nil, err
	}
	if cp.Format != DataCheckpointFormat {
		return nil, errors.New("unsupported data checkpoint format")
	}
	return &cp, nil
}

// SaveDataCheckpoint persists a compact vector-free DataCheckpoint built from
// current WAL memory state (or explicit snapshot), capping future restart
// replay to only the short WAL suffix after cp.CheckpointLSN.
func (r *Repository) SaveDataCheckpoint(ctx context.Context, cp DataCheckpoint) error {
	if cp.Format == "" {
		cp.Format = DataCheckpointFormat
	}
	if cp.Format != DataCheckpointFormat {
		return errors.New("unsupported data checkpoint format")
	}
	if cp.CreatedMS == 0 {
		cp.CreatedMS = time.Now().UnixMilli()
	}
	tx, err := r.begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	existing, err := LoadDataCheckpoint(ctx, tx, r.Prefix)
	if err != nil {
		return err
	}
	if existing != nil && cp.CheckpointLSN < existing.CheckpointLSN {
		return nil
	}
	if err := putJSON(tx, dataCheckpointKey(r.Prefix), cp); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// SnapshotDataCheckpoint extracts a compact vector-free DataCheckpoint from an
// active dataWALMemory without copying any vector slices.
func (m *dataWALMemory) SnapshotDataCheckpoint(routing *ClusterRouting, nowMS int64) DataCheckpoint {
	m.mu.Lock()
	defer m.mu.Unlock()
	recs := make(map[string]DataRecordMeta, len(m.latest))
	for id, rec := range m.latest {
		meta := DataRecordMeta{
			Revision: rec.Revision,
			Deleted:  rec.Deleted,
		}
		if routing != nil && !rec.Deleted && len(rec.Vector) > 0 {
			meta.LastCluster = routing.target(rec.Vector)
		}
		recs[id] = meta
	}
	return DataCheckpoint{
		Format:        DataCheckpointFormat,
		CheckpointLSN: m.state.end,
		BatchNumber:   m.state.number,
		CreatedMS:     nowMS,
		Records:       recs,
	}
}

// TruncateDataWAL physically deletes contiguous packed WAL batches whose last
// LSN is <= safeLSN and advances log-floor to match. Never deletes any batch
// crossing or exceeding safeLSN.
func (r *Repository) TruncateDataWAL(ctx context.Context, safeLSN uint64, maxBatches int) (WALCompactionReport, error) {
	if maxBatches <= 0 {
		maxBatches = 512
	}
	report := WALCompactionReport{SafeLSN: safeLSN}
	if safeLSN == 0 {
		return report, nil
	}
	tx, err := r.begin()
	if err != nil {
		return report, err
	}
	defer tx.Rollback()

	floor, err := r.readCounter(ctx, tx, "log-floor")
	if err != nil {
		return report, err
	}
	report.NewFloor = floor

	it, err := tx.Iter([]byte(r.Prefix+"wal/"), []byte(r.Prefix+"wal0"))
	if err != nil {
		return report, err
	}
	defer it.Close()

	var toDelete [][]byte
	var highestDeleted uint64
	for it.Valid() && len(toDelete) < maxBatches {
		if err := ctx.Err(); err != nil {
			return report, err
		}
		var b mutationLogBatch
		if err := json.Unmarshal(it.Value(), &b); err != nil {
			return report, err
		}
		if b.last() > safeLSN {
			break
		}
		keyCopy := append([]byte(nil), it.Key()...)
		toDelete = append(toDelete, keyCopy)
		if b.last() > highestDeleted {
			highestDeleted = b.last()
		}
		if err := it.Next(); err != nil {
			return report, err
		}
	}
	if len(toDelete) == 0 {
		return report, nil
	}
	for _, k := range toDelete {
		if err := tx.Delete(k); err != nil {
			return report, err
		}
	}
	if highestDeleted > floor {
		if err := tx.Set([]byte(r.Prefix+"log-floor"), []byte(strconv.FormatUint(highestDeleted, 10))); err != nil {
			return report, err
		}
		report.NewFloor = highestDeleted
	}
	if err := tx.Commit(ctx); err != nil {
		return report, err
	}
	report.DeletedBatches = len(toDelete)
	return report, nil
}

// WriteTTLReceipt writes an idempotency receipt into an hourly time bucket so
// expired buckets can be range-deleted in bulk without scanning live receipts.
func WriteTTLReceipt(tx transactionAPI, prefix, requestID string, ack receipt, nowMS int64) error {
	if ack.CreatedMS == 0 {
		ack.CreatedMS = nowMS
	}
	bucket := receiptTTLBucket(ack.CreatedMS)
	return putJSON(tx, receiptTTLKey(prefix, bucket, requestID), ack)
}

// GCExpiredReceiptBuckets deletes all hourly-bucketed receipts strictly older
// than nowMS - ttl (bounded to maxKeys per transaction).
func (r *Repository) GCExpiredReceiptBuckets(ctx context.Context, nowMS int64, ttl time.Duration, maxKeys int) (int, error) {
	if ttl <= 0 {
		ttl = DefaultReceiptTTL
	}
	if maxKeys <= 0 {
		maxKeys = 2048
	}
	cutoffMS := nowMS - ttl.Milliseconds()
	if cutoffMS <= 0 {
		return 0, nil
	}
	cutoffBucket := receiptTTLBucket(cutoffMS)
	start := []byte(receiptTTLPrefix(r.Prefix))
	// End key is the start of cutoffBucket (exclusive): deletes all buckets < cutoffBucket.
	end := []byte(fmt.Sprintf("%s%012d/", receiptTTLPrefix(r.Prefix), cutoffBucket))
	if bytes.Compare(start, end) >= 0 {
		return 0, nil
	}

	tx, err := r.begin()
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()

	it, err := tx.Iter(start, end)
	if err != nil {
		return 0, err
	}
	defer it.Close()

	var keys [][]byte
	for it.Valid() && len(keys) < maxKeys {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		keys = append(keys, append([]byte(nil), it.Key()...))
		if err := it.Next(); err != nil {
			return 0, err
		}
	}
	if len(keys) == 0 {
		return 0, nil
	}
	for _, k := range keys {
		if err := tx.Delete(k); err != nil {
			return 0, err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, err
	}
	return len(keys), nil
}

// CompactDataPartitionWAL computes the safe global truncation watermark for a
// Data Partition across its DataCheckpoint and every bound Index Partition's
// durable CheckpointSources, then truncates old WAL batches and GCs expired
// receipt buckets.
func (c *ClusterService) CompactDataPartitionWAL(ctx context.Context, id DataPartitionID, ttl time.Duration) (WALCompactionReport, error) {
	repo := c.data[id]
	if repo == nil {
		return WALCompactionReport{}, fmt.Errorf("unknown data partition %d", id)
	}
	tx, err := repo.begin()
	if err != nil {
		return WALCompactionReport{}, err
	}
	cp, err := LoadDataCheckpoint(ctx, tx, repo.Prefix)
	_ = tx.Rollback()
	if err != nil {
		return WALCompactionReport{}, err
	}
	var safeLSN uint64
	if cp != nil {
		safeLSN = cp.CheckpointLSN
	}

	// Bound safeLSN by the minimum durable CheckpointSources across all bound indexes.
	if safeLSN > 0 && c.coordinator != nil {
		srcKey := fmt.Sprint(id)
		hasBound := false
		for _, b := range c.layout.Bindings {
			if c.layout.Routing == nil && b.Data != id {
				continue
			}
			hasBound = true
			h, err := (graphJournal{c: c.coordinator, id: b.Index}).Head(ctx)
			if err != nil {
				return WALCompactionReport{}, err
			}
			idxFloor := h.CheckpointSources[srcKey]
			if idxFloor < safeLSN {
				safeLSN = idxFloor
			}
		}
		if !hasBound {
			safeLSN = 0
		}
	}

	report, err := repo.TruncateDataWAL(ctx, safeLSN, 512)
	if err != nil {
		return report, err
	}
	deletedReceipts, err := repo.GCExpiredReceiptBuckets(ctx, time.Now().UnixMilli(), ttl, 2048)
	if err != nil {
		return report, err
	}
	report.DeletedReceipts = deletedReceipts
	return report, nil
}
