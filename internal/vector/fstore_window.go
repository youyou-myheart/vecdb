//go:build fstore

package vector

import (
	"context"
	"encoding/json"

	"example.com/vector-storage/internal/blobstate"
	fstore "github.com/youyou-myheart/FStore/bindings/go"
)

// A consumer needs the WAL floor, tail and bounded rows as one view. Writers
// can read the same tail alongside the current records and request receipts.
func (t *fstoreTransaction) logWindow(ctx context.Context, r *Repository, keys [][]byte, after, through uint64, limit int) (blobstate.Response, LogBatch, error) {
	first, end := r.Prefix+"log/", r.Prefix+"log0"
	if err := t.selectGroup(ctx, []byte(first)); err != nil {
		return blobstate.Response{}, LogBatch{}, err
	}
	q := blobstate.Request{Op: "window", TailStart: first, TailEnd: end}
	for _, key := range keys {
		if err := t.selectGroup(ctx, key); err != nil {
			return blobstate.Response{}, LogBatch{}, err
		}
		q.Keys = append(q.Keys, string(key))
	}
	if limit > 0 && after < ^uint64(0) && (through == 0 || through > after) {
		q.Start, q.End, q.Limit = string(r.logKey(after+1)), end, limit
		if through != 0 {
			q.End = string(r.logKey(through)) + "\x00"
		}
	}
	v, err := t.read(ctx, q)
	var batch LogBatch
	if err != nil {
		return v, batch, err
	}
	for _, row := range v.Points {
		if row.Key == r.Prefix+"log-floor" {
			if err = json.Unmarshal(row.Value, &batch.Floor); err != nil {
				return v, batch, err
			}
		}
	}
	batch.Head = batch.Floor
	if v.TailKey != "" {
		batch.Head, err = parseLogTail(first, []byte(v.TailKey))
	}
	return v, batch, err
}

func (t *fstoreTransaction) batchGetWithTail(ctx context.Context, r *Repository, keys [][]byte) (map[string][]byte, uint64, error) {
	v, batch, err := t.logWindow(ctx, r, keys, 0, 0, 0)
	if err != nil {
		return nil, 0, err
	}
	values := make(map[string][]byte, len(keys))
	for _, row := range v.Points {
		values[row.Key] = row.Value
	}
	return values, batch.Head, nil
}

func (t *fstoreTransaction) readLogWindow(ctx context.Context, r *Repository, after, through uint64, limit, byteLimit int) (LogBatch, error) {
	v, batch, err := t.logWindow(ctx, r, [][]byte{[]byte(r.Prefix + "log-floor")}, after, through, limit)
	if err != nil {
		return LogBatch{}, err
	}
	return r.consumeEvents(ctx, batch, after, through, limit, byteLimit, func(_, _ []byte) (iteratorAPI, error) {
		it := &fstoreIterator{}
		for _, row := range v.Rows {
			it.page.Entries = append(it.page.Entries, fstore.Entry{Key: []byte(row.Key), Value: row.Value})
		}
		return it, it.advance()
	})
}
