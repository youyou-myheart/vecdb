//go:build fstore

package vector

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"example.com/vector-storage/internal/blobstate"
	fstore "github.com/youyou-myheart/FStore/bindings/go"
)

var fstoreRootKey = []byte("\x00vecdb/blob-state-v1")

type fstoreJournalStorage struct {
	client *fstore.Client
	block  int
}

func (s *fstoreJournalStorage) Root(ctx context.Context, domain string) ([]byte, error) {
	g := s.client.Group([]byte(domain))
	raw, found, err := g.Get(ctx, fstoreRootKey)
	if err != nil || found {
		return raw, err
	}
	// An old namespace must never appear empty just because the new root is
	// absent. Migration must be offline; mixed old/new writers are unsupported.
	v, err := g.Do(ctx, fstore.Request{Op: fstore.Scan, Limit: 1})
	if err != nil {
		return nil, err
	}
	if len(v.Entries) > 0 {
		if bytes.Equal(v.Entries[0].Key, fstoreRootKey) {
			return v.Entries[0].Value, nil
		}
		return nil, blobstate.ErrLegacy
	}
	return nil, nil
}
func (s *fstoreJournalStorage) CAS(ctx context.Context, domain string, old, next []byte, id string) (bool, error) {
	exists := len(old) > 0
	checks := []fstore.Compare{{Key: fstoreRootKey, Exists: &exists, Value: old, CompareValue: exists}}
	if !exists {
		absent := false
		checks = append(checks, fstore.Compare{Key: fstoreStamp, Exists: &absent})
	}
	v, err := s.client.Group([]byte(domain)).ConditionalWrite(ctx, id, checks, []fstore.Mutation{{Key: fstoreRootKey, Value: next}}, nil)
	return v.Matched, err
}
func (s *fstoreJournalStorage) Create(ctx context.Context, name string) (blobstate.Writer, error) {
	signature := sha256.Sum256([]byte(name))
	w, err := s.client.CreateBlob(ctx, "vecdb-state/"+name, hex.EncodeToString(signature[:]))
	if err != nil {
		return nil, err
	}
	return &fstoreJournalWriter{storage: s, writer: w}, nil
}
func (s *fstoreJournalStorage) Seal(ctx context.Context, id uint64) (io.ReadCloser, error) {
	v, err := s.client.FinalizeBlob(ctx, id)
	if err != nil {
		return nil, err
	}
	if !v.Finalized || v.FreezePending {
		return nil, errors.New("journal Blob closing has not fenced every extent")
	}
	chunks, err := s.client.ListBlobChunks(ctx, id)
	if err != nil {
		return nil, err
	}
	var total uint64
	for _, c := range chunks {
		if c.Flags&1 == 0 || c.Flags&2 != 0 {
			return nil, errors.New("journal Blob has an unclosed extent")
		}
		total += c.Length
	}
	if total != v.Length {
		return nil, errors.New("journal Blob extent lengths differ")
	}
	return &fstoreObjectReader{ctx: ctx, b: &fstoreBlobs{client: s.client, block: 1 << 20}, chunks: chunks}, nil
}
func (s *fstoreJournalStorage) Delete(ctx context.Context, id uint64) error {
	_, err := s.client.DeleteBlob(ctx, id)
	return err
}

type fstoreJournalWriter struct {
	storage *fstoreJournalStorage
	writer  *fstore.BlobWriter
	length  uint64
}

func (w *fstoreJournalWriter) ID() uint64 { return w.writer.SeqID() }
func (w *fstoreJournalWriter) Append(ctx context.Context, data []byte) error {
	for len(data) > 0 {
		n := min(len(data), w.storage.block)
		length, err := w.writer.Append(ctx, data[:n])
		if err != nil {
			var native *fstore.Error
			if errors.As(err, &native) && (native.Category == fstore.Transport || strings.Contains(native.Message, "replica commit incomplete")) {
				return fmt.Errorf("%w: %w", blobstate.ErrUnavailable, err)
			}
			return err
		}
		w.length = length
		data = data[n:]
	}
	return nil
}
func (w *fstoreJournalWriter) Close(ctx context.Context) error {
	if err := w.writer.Close(ctx); err != nil {
		return err
	}
	v, err := w.storage.client.FinalizeBlob(ctx, w.ID())
	if err != nil {
		return err
	}
	if !v.Finalized || v.FreezePending || v.Length != w.length {
		return errors.New("journal Blob final length mismatch")
	}
	return nil
}
func (w *fstoreJournalWriter) Release(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	return w.writer.Release(ctx)
}

// This facade preserves the existing object/transaction call sites, but every
// condition is evaluated by the journal owner against memory and written to
// Blob. The only FMeta ConditionalWrite is Storage.CAS during writer election.
type fstoreJournalGroup struct {
	node   *blobstate.Node
	domain string
	client *fstore.Client
}

func (g *fstoreJournalGroup) Shard(ctx context.Context) (uint32, error) {
	return g.client.Group([]byte(g.domain)).Shard(ctx)
}
func (g *fstoreJournalGroup) ScanAll(ctx context.Context, o fstore.ScanOptions) ([]fstore.Entry, error) {
	var out []fstore.Entry
	for {
		v, err := g.Do(ctx, fstore.Request{Op: fstore.Scan, Key: o.Prefix, Start: o.Start, End: o.End, Cursor: o.Cursor, Limit: o.Limit, Reverse: o.Reverse})
		if err != nil {
			return nil, err
		}
		out = append(out, v.Entries...)
		if !v.More {
			return out, nil
		}
		o.Cursor = v.Cursor
	}
}

func (g *fstoreJournalGroup) Get(ctx context.Context, key []byte) ([]byte, bool, error) {
	v, err := g.Do(ctx, fstore.Request{Op: fstore.Get, Key: key})
	return v.Value, v.Found, err
}
func (g *fstoreJournalGroup) Write(ctx context.Context, id string, mutations []fstore.Mutation) (uint64, error) {
	v, err := g.Do(ctx, fstore.Request{Op: fstore.Write, RequestID: id, Mutations: mutations})
	return v.LSN, err
}
func (g *fstoreJournalGroup) ConditionalWrite(ctx context.Context, id string, compares []fstore.Compare, mutations []fstore.Mutation, lease *fstore.Lease) (fstore.Result, error) {
	if lease != nil {
		return fstore.Result{}, errors.New("Blob state does not accept FMeta lease guards")
	}
	return g.Do(ctx, fstore.Request{Op: fstore.ConditionalWrite, RequestID: id, Compares: compares, Mutations: mutations})
}

type journalCursor struct {
	Version           uint64
	Start, End, After string
	Reverse           bool
}

func (g *fstoreJournalGroup) Do(ctx context.Context, q fstore.Request) (fstore.Result, error) {
	r := blobstate.Request{Domain: g.domain, Revision: q.Revision, Expected: q.ExpectedRevision, ID: q.RequestID}
	switch q.Op {
	case fstore.Get:
		r.Op = "read"
		r.Start = string(q.Key)
		r.End = string(append(bytes.Clone(q.Key), 0))
		r.Limit = 1
	case fstore.Scan:
		r.Op = "read"
		r.Start = string(q.Start)
		r.End = string(q.End)
		r.Limit = int(q.Limit)
		r.Reverse = q.Reverse
		if r.Limit == 0 {
			r.Limit = 128
		}
		if len(q.Key) > 0 {
			r.Start = string(q.Key)
			r.End = string(prefixEnd(q.Key))
		}
		if r.End == "" {
			r.End = "\xff"
		}
		if q.HasAfter {
			r.After = string(q.After)
		}
		if len(q.Cursor) > 0 {
			var cursor journalCursor
			if json.Unmarshal(q.Cursor, &cursor) != nil || cursor.Start != r.Start || cursor.End != r.End || cursor.Reverse != r.Reverse {
				return fstore.Result{}, errors.New("invalid Blob state cursor")
			}
			r.After = cursor.After
			r.Revision = cursor.Version
			r.Expected = true
		}
	case fstore.Write, fstore.ConditionalWrite:
		r.Op = "commit"
		for _, m := range q.Mutations {
			r.Mutations = append(r.Mutations, blobstate.Mutation{Key: string(m.Key), Value: m.Value, Delete: m.Delete})
		}
		for _, c := range q.Compares {
			compare := blobstate.Compare{Key: string(c.Key), Value: c.Value, CompareValue: c.CompareValue}
			if c.Exists != nil {
				compare.HasExists = true
				compare.Exists = *c.Exists
			}
			r.Compares = append(r.Compares, compare)
		}
	default:
		return fstore.Result{}, fmt.Errorf("unsupported Blob state operation %d", q.Op)
	}
	v, err := g.node.Execute(ctx, r)
	if errors.Is(err, blobstate.ErrConflict) {
		err = transactionConflict()
	}
	if err != nil {
		return fstore.Result{}, err
	}
	out := fstore.Result{GroupRevision: v.Revision, LSN: v.Revision, Matched: v.Matched, FailedCompare: v.Failed, More: v.More}
	for _, row := range v.Rows {
		out.Entries = append(out.Entries, fstore.Entry{Key: []byte(row.Key), Value: row.Value})
	}
	if q.Op == fstore.Get && len(v.Rows) > 0 {
		out.Found = true
		out.Value = v.Rows[0].Value
	}
	if v.More && len(v.Rows) > 0 {
		out.Cursor, _ = json.Marshal(journalCursor{v.Revision, r.Start, r.End, v.Rows[len(v.Rows)-1].Key, r.Reverse})
	}
	return out, nil
}
