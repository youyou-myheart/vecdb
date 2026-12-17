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

	"example.com/vector-storage/internal/blobstate"
	"github.com/google/uuid"
	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	tikverr "github.com/tikv/client-go/v2/error"
	fstore "github.com/youyou-myheart/FStore/bindings/go"
)

var ErrCrossRoute = errors.New("FStore transaction crosses route groups")

// Legacy stamp is read only to detect incompatible KV-format namespaces.
var fstoreStamp = []byte("\x00vecdb/transaction-v1")

type fstoreBackend struct {
	client           *fstore.Client
	prefix           string
	objects          *fstoreBlobs
	journal          *blobstate.Node
	partitionDomains bool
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
	b := &fstoreBackend{
		client:           c,
		prefix:           "vector-v0/" + hex.EncodeToString([]byte(namespace)) + "/",
		partitionDomains: o.PartitionDomains,
	}
	storage := &fstoreJournalStorage{client: c, block: o.WriteBlockBytes}
	authority, err := newJournalAuthority(o, storage)
	if err != nil {
		c.Close()
		return nil, nil, err
	}
	b.journal, err = blobstate.Open(storage, blobstate.Options{Authority: authority, Listen: o.JournalListen, Advertise: o.JournalAdvertise, SegmentBytes: o.JournalSegmentBytes, CheckpointBytes: o.JournalCheckpointBytes})
	if err != nil {
		c.Close()
		return nil, nil, err
	}
	b.objects = newFStoreBlobs(c, o.Bucket, o.WriteBlockBytes, b.journal)
	maxRecords := o.MutationGroupRecords
	if maxRecords < 0 || maxRecords > maxMutationGroupRecords {
		b.journal.Close()
		c.Close()
		return nil, nil, fmt.Errorf("MutationGroupRecords must be 0..%d", maxMutationGroupRecords)
	}
	maxBytes := o.MutationGroupBytes
	if maxBytes < 0 || maxBytes > maxMutationGroupBytes {
		b.journal.Close()
		c.Close()
		return nil, nil, fmt.Errorf("MutationGroupBytes must be 0..%d", maxMutationGroupBytes)
	}
	writes := &localMutationGroups{
		splitRejected: fstoreBatchTooLarge,
		maxRecords:    maxRecords,
		maxBytes:      maxBytes,
	}
	r := &Repository{
		Prefix:               b.prefix,
		Dimension:            dimension,
		transactionalFencing: true,
		partitionDomains:     o.PartitionDomains,
		localMutations:       writes,
		blobStats:            b.journal.Stats,
	}
	r.beginTxn = func() (transactionAPI, error) {
		// Physical time is ONLY a takeover/GC scheduling hint on this backend.
		// Authority is checked through the durable journal root and in-memory epochs. No PD TSO,
		// commit-TS upper bound, or cached clock-based read lease is advertised.
		return &fstoreTransaction{backend: b, ts: uint64(time.Now().UnixMilli()) << 18,
			pending: make(map[string]*[]byte), ctx: context.Background(), requestID: uuid.NewString()}, nil
	}
	var closeOnce sync.Once
	var closeErr error
	r.closeBackend = func() error {
		closeOnce.Do(func() { writes.close(); b.objects.close(); closeErr = errors.Join(b.journal.Close(), c.Close()) })
		return closeErr
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err = r.ensureSchema(ctx); err != nil {
		r.Close()
		return nil, nil, err
	}
	return r, &Objects{Client: b.objects, Bucket: o.Bucket, probeOnEnsure: true}, nil
}

func isFourDigits(s string) bool {
	if len(s) != 4 {
		return false
	}
	for i := 0; i < 4; i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

// One namespace (including all cluster partitions) is one transaction domain by
// default. Multi-tenant collections always have independent domains. When
// partitionDomains is enabled for standalone PartitionedService, each data/XXXX
// and its 1:1 index/index-XXXX share an independent partition domain so writes
// scale horizontally across FStore Blob writers.
func (b *fstoreBackend) domainScope(key []byte) (domain, scope string, err error) {
	if !bytes.HasPrefix(key, []byte(b.prefix)) {
		return "", "", ErrCrossRoute
	}
	rest := strings.TrimPrefix(string(key), b.prefix)
	if strings.HasPrefix(rest, "tenants/") {
		parts := strings.SplitN(rest, "/", 4)
		if len(parts) != 4 || parts[1] == "" || parts[2] == "" {
			return "", "", ErrCrossRoute
		}
		d := b.prefix + strings.Join(parts[:3], "/") + "/"
		return d, d, nil
	}
	if b.partitionDomains {
		if strings.HasPrefix(rest, "data/") && len(rest) > 10 && rest[9] == '/' && isFourDigits(rest[5:9]) {
			d := b.prefix + rest[:10]
			return d, d, nil
		}
		if strings.HasPrefix(rest, "index/index-") && len(rest) > 17 && rest[16] == '/' && isFourDigits(rest[12:16]) {
			part := rest[12:16]
			return b.prefix + "data/" + part + "/", b.prefix + rest[:17], nil
		}
	}
	return b.prefix, b.prefix, nil
}

func (b *fstoreBackend) domain(key []byte) (string, error) {
	d, _, err := b.domainScope(key)
	return d, err
}

func fstoreConflict(err error) error {
	if errors.Is(err, blobstate.ErrConflict) {
		return transactionConflict()
	}
	var fe *fstore.Error
	if errors.As(err, &fe) && fe.Category == 3 && fe.Code == 3 {
		return transactionConflict()
	}
	return err
}

func fstoreBatchTooLarge(err error) bool {
	var remote *fstore.Error
	return errors.As(err, &remote) && remote.Category == fstore.Remote && remote.Code == 1 &&
		(strings.Contains(remote.Message, "FSM command exceeds configured LogChunk capacity") ||
			strings.Contains(remote.Message, "conditional batch requires request_id, compares and bounded payload"))
}
func transactionConflict() error {
	return fmt.Errorf("FStore transaction revision changed: %w", tikverr.NewErrWriteConflictWithArgs(0, 0, 0, nil, kvrpcpb.WriteConflict_Optimistic))
}

type fstoreTransaction struct {
	backend      *fstoreBackend
	group        *fstoreJournalGroup
	domain       string
	ts, revision uint64
	pinned       bool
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
	t.group = &fstoreJournalGroup{node: t.backend.journal, client: t.backend.client, domain: "vecdb-txn-v1/" + domain}
	t.domain, t.ctx = domain, ctx
	return nil
}

// The first actual read pins its own revision, including a missing key.
// Blind writes still pin before staging any mutations.
func (t *fstoreTransaction) read(ctx context.Context, q blobstate.Request) (blobstate.Response, error) {
	q.Domain, q.Expected, q.Revision = t.group.domain, t.pinned, t.revision
	v, err := t.backend.journal.Execute(ctx, q)
	if err != nil {
		return blobstate.Response{}, fstoreConflict(err)
	}
	t.revision, t.pinned = v.Revision, true
	return v, nil
}

func (t *fstoreTransaction) prepareWrite(key []byte) error {
	if err := t.selectGroup(t.ctx, key); err != nil {
		return err
	}
	if !t.pinned {
		_, err := t.read(t.ctx, blobstate.Request{Op: "get"})
		return err
	}
	return nil
}
func (t *fstoreTransaction) scan(ctx context.Context, start, end, cursor []byte, limit uint32, reverse bool) (fstore.Result, error) {
	domain, scope, err := t.backend.domainScope(start)
	if err != nil {
		t.aborted = err
		return fstore.Result{}, err
	}
	if err := t.selectGroup(ctx, start); err != nil {
		return fstore.Result{}, err
	}
	// End may be prefixSuccessor(scope), but must not extend outside it.
	if len(end) == 0 || bytes.Compare(end, prefixEnd([]byte(scope))) > 0 {
		t.aborted = ErrCrossRoute
		return fstore.Result{}, ErrCrossRoute
	}
	if domain == t.backend.prefix {
		guarded := [][]byte{[]byte(t.backend.prefix + "tenants/")}
		if t.backend.partitionDomains {
			guarded = append(guarded, []byte(t.backend.prefix+"data/"), []byte(t.backend.prefix+"index/index-"))
		}
		for _, g := range guarded {
			if bytes.Compare(start, prefixEnd(g)) < 0 && bytes.Compare(end, g) > 0 {
				t.aborted = ErrCrossRoute
				return fstore.Result{}, ErrCrossRoute
			}
		}
	}
	v, err := t.group.Do(ctx, fstore.Request{Op: fstore.Scan, Start: start, End: end, Cursor: cursor, Limit: limit, Reverse: reverse, ExpectedRevision: t.pinned, Revision: t.revision})
	if err == nil {
		t.revision, t.pinned = v.GroupRevision, true
	}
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
	v, err := t.read(ctx, blobstate.Request{Op: "get", Keys: []string{string(key)}})
	if err != nil {
		return nil, err
	}
	if len(v.Rows) == 0 {
		return nil, tikverr.ErrNotExist
	}
	return v.Rows[0].Value, nil
}
func (t *fstoreTransaction) Set(key, value []byte) error {
	if t.submission != nil {
		return errors.New("cannot edit submitted transaction")
	}
	if err := t.prepareWrite(key); err != nil {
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
	if err := t.prepareWrite(key); err != nil {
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
	// Retain the bounded application batch contract. One Blob frame may span
	// many Append calls, but never apply a partial business batch.
	if len(t.pending) > 4088 {
		return errors.New("FStore transaction exceeds 4088 user mutations")
	}
	if t.submission == nil {
		keys := make([]string, 0, len(t.pending))
		for k := range t.pending {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		q := fstore.Request{Op: fstore.Write, RequestID: t.requestID, ExpectedRevision: true, Revision: t.revision}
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

func (t *fstoreTransaction) BatchGet(ctx context.Context, keys [][]byte) (map[string][]byte, error) {
	out := make(map[string][]byte, len(keys))
	if len(keys) == 0 {
		return out, nil
	}
	q := blobstate.Request{Op: "get"}
	for _, key := range keys {
		if err := t.selectGroup(ctx, key); err != nil {
			return nil, err
		}
		q.Keys = append(q.Keys, string(key))
	}
	r, err := t.read(ctx, q)
	if err != nil {
		return nil, fstoreConflict(err)
	}
	for _, row := range r.Rows {
		out[row.Key] = row.Value
	}
	for _, key := range keys {
		if value, ok := t.pending[string(key)]; ok {
			if value == nil {
				delete(out, string(key))
			} else {
				out[string(key)] = bytes.Clone(*value)
			}
		}
	}
	return out, nil
}
