//go:build fstore

package vector

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	tikverr "github.com/tikv/client-go/v2/error"
	fstore "github.com/youyou-myheart/FStore/bindings/go"
)

var ErrCrossRoute = errors.New("FStore transaction crosses route groups")

// Private adapter key, outside every vecdb user range. ALL writes to these
// private route groups must go through this adapter. The CAS stamp protects
// absent keys and range phantoms as well as point reads, without distributed 2PC.
var fstoreStamp = []byte("\x00vecdb/transaction-v1")

type fstoreBackend struct {
	client  *fstore.Client
	prefix  string
	objects *fstoreBlobs
}

func OpenFStore(o FStoreOptions, namespace string, dimension int) (*Repository, *Objects, error) {
	if namespace == "" || dimension < 1 || dimension > 4096 {
		return nil, nil, errors.New("invalid collection configuration")
	}
	if o.WriteBlockBytes == 0 {
		o.WriteBlockBytes = 65536
	}
	if o.WriteBlockBytes < 1 || o.WriteBlockBytes > 8<<20 || o.Bucket == "" {
		return nil, nil, errors.New("invalid FStore bucket or write block size")
	}
	c, err := fstore.Open(fstore.Options{Master: o.Master, Pool: o.Pool, Timeout: o.Timeout})
	if err != nil {
		return nil, nil, err
	}
	b := &fstoreBackend{client: c, prefix: "vector-v0/" + hex.EncodeToString([]byte(namespace)) + "/"}
	b.objects = newFStoreBlobs(c, o.Bucket, o.WriteBlockBytes)
	r := &Repository{Prefix: b.prefix, Dimension: dimension, transactionalFencing: true}
	r.beginTxn = func() (transactionAPI, error) {
		// Physical time is ONLY a takeover/GC scheduling hint on this backend.
		// Authority is checked through CAS epochs on every operation. No PD TSO,
		// commit-TS upper bound, or cached clock-based read lease is advertised.
		return &fstoreTransaction{backend: b, ts: uint64(time.Now().UnixMilli()) << 18,
			pending: make(map[string]*[]byte), ctx: context.Background(), requestID: uuid.NewString()}, nil
	}
	var closeOnce sync.Once
	var closeErr error
	r.closeBackend = func() error { closeOnce.Do(func() { b.objects.close(); closeErr = c.Close() }); return closeErr }
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err = r.ensureSchema(ctx); err != nil {
		r.Close()
		return nil, nil, err
	}
	return r, &Objects{Client: b.objects, Bucket: o.Bucket, probeOnEnsure: true}, nil
}

// One namespace (including all cluster partitions) is one transaction domain.
// Multi-tenant collections have independent domains; Catalog uses the root.
func (b *fstoreBackend) domain(key []byte) (string, error) {
	if !bytes.HasPrefix(key, []byte(b.prefix)) {
		return "", ErrCrossRoute
	}
	rest := strings.TrimPrefix(string(key), b.prefix)
	if strings.HasPrefix(rest, "tenants/") {
		parts := strings.SplitN(rest, "/", 4)
		if len(parts) != 4 || parts[1] == "" || parts[2] == "" {
			return "", ErrCrossRoute
		}
		return b.prefix + strings.Join(parts[:3], "/") + "/", nil
	}
	return b.prefix, nil
}

func fstoreConflict(err error) error {
	var fe *fstore.Error
	if errors.As(err, &fe) && fe.Category == 3 && fe.Code == 3 {
		return transactionConflict()
	}
	return err
}
func transactionConflict() error {
	return fmt.Errorf("FStore transaction revision changed: %w", tikverr.NewErrWriteConflictWithArgs(0, 0, 0, nil, kvrpcpb.WriteConflict_Optimistic))
}

type fstoreTransaction struct {
	backend      *fstoreBackend
	group        *fstore.Group
	domain       string
	ts, revision uint64
	stamp        []byte
	stampExists  bool
	pending      map[string]*[]byte
	ctx          context.Context
	requestID    string
	closed       bool
	aborted      error
	// A transport error can mean a committed batch. Keep the exact request for
	// Commit retries, and forbid edits after the first submission.
	submission *fstore.Request
}

func (t *fstoreTransaction) StartTS() uint64 { return t.ts }
func (t *fstoreTransaction) Rollback() error { t.closed = true; t.pending = nil; return nil }
func (t *fstoreTransaction) selectGroup(ctx context.Context, key []byte) error {
	if t.aborted != nil {
		return t.aborted
	}
	if t.closed {
		return errors.New("transaction closed")
	}
	domain, err := t.backend.domain(key)
	if err != nil {
		t.aborted = err
		return err
	}
	if t.group != nil {
		if domain != t.domain {
			t.aborted = ErrCrossRoute
			return ErrCrossRoute
		}
		return nil
	}
	g := t.backend.client.Group([]byte("vecdb-txn-v1/" + domain))
	v, err := g.Do(ctx, fstore.Request{Op: fstore.Scan, Start: fstoreStamp, End: append(bytes.Clone(fstoreStamp), 0), Limit: 1})
	if err != nil {
		return fstoreConflict(err)
	}
	t.group, t.domain, t.revision, t.ctx = g, domain, v.GroupRevision, ctx
	if len(v.Entries) > 0 {
		t.stampExists = true
		t.stamp = bytes.Clone(v.Entries[0].Value)
	}
	return nil
}
func (t *fstoreTransaction) scan(ctx context.Context, start, end, cursor []byte, limit uint32, reverse bool) (fstore.Result, error) {
	if err := t.selectGroup(ctx, start); err != nil {
		return fstore.Result{}, err
	}
	// End may be prefixSuccessor(domain), but must not extend outside it.
	if len(end) == 0 || bytes.Compare(end, prefixEnd([]byte(t.domain))) > 0 {
		t.aborted = ErrCrossRoute
		return fstore.Result{}, ErrCrossRoute
	}
	if t.domain == t.backend.prefix {
		collections := []byte(t.backend.prefix + "tenants/")
		if bytes.Compare(start, prefixEnd(collections)) < 0 && bytes.Compare(end, collections) > 0 {
			t.aborted = ErrCrossRoute
			return fstore.Result{}, ErrCrossRoute
		}
	}
	v, err := t.group.Do(ctx, fstore.Request{Op: fstore.Scan, Start: start, End: end, Cursor: cursor, Limit: limit, Reverse: reverse, ExpectedRevision: true, Revision: t.revision})
	return v, fstoreConflict(err)
}
func prefixEnd(prefix []byte) []byte {
	out := bytes.Clone(prefix)
	for i := len(out) - 1; i >= 0; i-- {
		if out[i] != 255 {
			out[i]++
			return out[:i+1]
		}
	}
	return nil
}
func (t *fstoreTransaction) Get(ctx context.Context, key []byte) ([]byte, error) {
	if err := t.selectGroup(ctx, key); err != nil {
		return nil, err
	}
	if p, ok := t.pending[string(key)]; ok {
		if p == nil {
			return nil, tikverr.ErrNotExist
		}
		return bytes.Clone(*p), nil
	}
	v, err := t.scan(ctx, key, append(bytes.Clone(key), 0), nil, 1, false)
	if err != nil {
		return nil, err
	}
	if len(v.Entries) == 0 {
		return nil, tikverr.ErrNotExist
	}
	return bytes.Clone(v.Entries[0].Value), nil
}
func (t *fstoreTransaction) Set(key, value []byte) error {
	if t.submission != nil {
		return errors.New("cannot edit submitted transaction")
	}
	if err := t.selectGroup(t.ctx, key); err != nil {
		return err
	}
	v := bytes.Clone(value)
	t.pending[string(key)] = &v
	return nil
}
func (t *fstoreTransaction) Delete(key []byte) error {
	if t.submission != nil {
		return errors.New("cannot edit submitted transaction")
	}
	if err := t.selectGroup(t.ctx, key); err != nil {
		return err
	}
	t.pending[string(key)] = nil
	return nil
}
func (t *fstoreTransaction) Commit(ctx context.Context) error {
	if t.aborted != nil {
		return t.aborted
	}
	if t.closed {
		return errors.New("transaction closed")
	}
	if len(t.pending) == 0 {
		t.closed = true
		return nil
	}
	// FMeta reserves entries for its own coordination metadata. Never split a
	// transaction to fit the RPC limit: splitting would destroy atomicity.
	if len(t.pending) > 4088 {
		return errors.New("FStore transaction exceeds 4088 user mutations")
	}
	if t.submission == nil {
		keys := make([]string, 0, len(t.pending))
		for k := range t.pending {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		q := fstore.Request{Op: fstore.ConditionalWrite, RequestID: t.requestID,
			Compares: []fstore.Compare{{Key: fstoreStamp, Exists: &t.stampExists, Value: t.stamp, CompareValue: t.stampExists}}}
		q.Mutations = append(q.Mutations, fstore.Mutation{Key: fstoreStamp, Value: []byte(t.requestID)})
		for _, k := range keys {
			p := t.pending[k]
			m := fstore.Mutation{Key: []byte(k), Delete: p == nil}
			if p != nil {
				m.Value = *p
			}
			q.Mutations = append(q.Mutations, m)
		}
		t.submission = &q
	}
	v, err := t.group.Do(ctx, *t.submission)
	if err != nil {
		return fstoreConflict(err)
	}
	t.closed = true
	if !v.Matched {
		return transactionConflict()
	}
	return nil
}

// Iter is paged and checks a stable group revision on every page. FStore has
// no historical MVCC snapshot: concurrent writes produce a retryable conflict.
func (t *fstoreTransaction) Iter(start, end []byte) (iteratorAPI, error) {
	page, err := t.scan(t.ctx, start, end, nil, 128, false)
	if err != nil {
		return nil, err
	}
	it := &fstoreIterator{tx: t, start: bytes.Clone(start), end: bytes.Clone(end), page: page}
	for k, v := range t.pending {
		if bytes.Compare([]byte(k), start) >= 0 && bytes.Compare([]byte(k), end) < 0 {
			it.pending = append(it.pending, pendingKV{k, v})
		}
	}
	sort.Slice(it.pending, func(i, j int) bool { return it.pending[i].key < it.pending[j].key })
	if err = it.advance(); err != nil {
		return nil, err
	}
	return it, nil
}

type pendingKV struct {
	key   string
	value *[]byte
}
type fstoreIterator struct {
	tx         *fstoreTransaction
	start, end []byte
	page       fstore.Result
	i, p       int
	pending    []pendingKV
	key, value []byte
	valid      bool
}

func (i *fstoreIterator) Valid() bool   { return i.valid }
func (i *fstoreIterator) Key() []byte   { return i.key }
func (i *fstoreIterator) Value() []byte { return i.value }
func (i *fstoreIterator) Close()        { i.valid = false; i.page.Entries = nil; i.pending = nil }
func (i *fstoreIterator) Next() error   { return i.advance() }
func (i *fstoreIterator) advance() error {
	i.valid = false
	for {
		if i.i == len(i.page.Entries) && i.page.More {
			p, e := i.tx.scan(i.tx.ctx, i.start, i.end, i.page.Cursor, 128, false)
			if e != nil {
				return e
			}
			i.page = p
			i.i = 0
		}
		hasRemote := i.i < len(i.page.Entries)
		hasPending := i.p < len(i.pending)
		if !hasRemote && !hasPending {
			return nil
		}
		if hasPending && (!hasRemote || i.pending[i.p].key <= string(i.page.Entries[i.i].Key)) {
			p := i.pending[i.p]
			i.p++
			if hasRemote && p.key == string(i.page.Entries[i.i].Key) {
				i.i++
			}
			if p.value == nil {
				continue
			}
			i.key = []byte(p.key)
			i.value = bytes.Clone(*p.value)
		} else {
			e := i.page.Entries[i.i]
			i.i++
			i.key = e.Key
			i.value = e.Value
		}
		i.valid = true
		return nil
	}
}
func (t *fstoreTransaction) edge(ctx context.Context, start, end []byte, reverse bool) ([]byte, []byte, error) {
	v, err := t.scan(ctx, start, end, nil, 1, reverse)
	if err != nil {
		return nil, nil, err
	}
	if len(v.Entries) == 0 {
		return nil, nil, tikverr.ErrNotExist
	}
	return v.Entries[0].Key, v.Entries[0].Value, nil
}
func (t *fstoreTransaction) Last(ctx context.Context, start, end []byte) ([]byte, []byte, error) {
	return t.edge(ctx, start, end, true)
}
func (t *fstoreTransaction) FirstKey(ctx context.Context, start, end []byte) ([]byte, error) {
	k, _, e := t.edge(ctx, start, end, false)
	return k, e
}
func (t *fstoreTransaction) LastKey(ctx context.Context, start, end []byte) ([]byte, error) {
	k, _, e := t.edge(ctx, start, end, true)
	return k, e
}
