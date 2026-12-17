package vector

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"example.com/vector-storage/internal/blobstate"
	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	tikverr "github.com/tikv/client-go/v2/error"
	"github.com/tikv/client-go/v2/txnkv"
	"github.com/tikv/client-go/v2/txnkv/transaction"
)

var ErrConflict = errors.New("revision or idempotency conflict")
var ErrNotFound = errors.New("not found")

type Record struct {
	ID       string            `json:"id"`
	Revision uint64            `json:"revision"`
	Vector   []float64         `json:"vector,omitempty"`
	Payload  map[string]string `json:"payload,omitempty"`
	Deleted  bool              `json:"deleted"`
}
type Mutation struct {
	RequestID        string            `json:"request_id"`
	Vector           []float64         `json:"vector,omitempty"`
	Payload          map[string]string `json:"payload,omitempty"`
	ExpectedRevision *uint64           `json:"expected_revision,omitempty"`
}
type receipt struct {
	Digest    string `json:"digest"`
	Record    Record `json:"record"`
	CreatedMS int64  `json:"created_ms,omitempty"`
}
type Repository struct {
	DataSnapshots    bool
	Retain           func(context.Context, transactionAPI, uint64) (uint64, error)
	Fence            func(context.Context, transactionAPI) error
	routing          *ClusterRouting
	collectionPrefix string
	IndexPrefix      string
	Client           *txnkv.Client
	Prefix           string
	Dimension        int
	pd               []string
	packed           *packedStore
	raw              *rawDataStore
	beginTxn         func() (transactionAPI, error)
	scanLimit        int
	closeBackend     func() error
	localMutations   *localMutationGroups
	// FStore uses epoch/CAS fencing on every operation, not PD timestamp leases.
	transactionalFencing bool
	// partitionDomains isolates each data/index partition into its own blobstate
	// domain and stores partition request receipts under the partition prefix.
	partitionDomains bool
	blobStats        func() []blobstate.DomainStats
}

// Close closes the storage client owned by this root repository.
func (r *Repository) Close() error {
	if r.closeBackend != nil {
		return r.closeBackend()
	}
	if r.Client != nil {
		return r.Client.Close()
	}
	return nil
}

func NewRepository(pd []string, namespace string, dimension int) (*Repository, error) {
	if dimension < 1 || dimension > 4096 || namespace == "" {
		return nil, errors.New("invalid collection configuration")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	// Raw logs and transactional ownership metadata share this TiKV cluster.
	// API v1 cannot safely mix them, including at automatic region splits.
	c, err := txnkv.NewClient(pd, txnkv.WithAPIVersion(kvrpcpb.APIVersion_V2))
	if err != nil {
		return nil, err
	}
	r := &Repository{Client: c, Prefix: "vector-v0/" + hex.EncodeToString([]byte(namespace)) + "/", Dimension: dimension, pd: append([]string(nil), pd...)}
	if err = r.ensureSchema(ctx); err != nil {
		c.Close()
		return nil, fmt.Errorf("open collection on TiKV API v2 (requires storage.api-version=2 and storage.enable-ttl=true; existing API v1 data must be migrated to a new cluster): %w", err)
	}
	return r, nil
}
func (r *Repository) Namespace() string {
	if r.IndexPrefix != "" {
		return r.IndexPrefix
	}
	return r.Prefix
}
func (r *Repository) VectorDimension() int { return r.Dimension }
func (r *Repository) begin() (transactionAPI, error) {
	if r.beginTxn != nil {
		tx, err := r.beginTxn()
		if err != nil {
			return nil, err
		}
		return r.wrapRawSnapshot(tx), nil
	}
	tx, err := r.Client.Begin()
	if err != nil {
		return nil, err
	}
	if r.packed != nil {
		return &packedSnapshot{tikvTransaction: tikvTransaction{tx}, store: r.packed}, nil
	}
	return r.wrapRawSnapshot(tikvTransaction{tx}), nil
}

// The suffix makes older writers fail their schema check on open. An in-place
// upgrade requires stopping all old processes before opening the namespace.
const dataLogSchemaSuffix = ":data-log=tail"

func (r *Repository) ensureSchema(ctx context.Context) error {
	tx, err := r.begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	key := []byte(r.Prefix + "schema")
	stored, err := tx.Get(ctx, key)
	base := fmt.Sprintf("v2:dimension=%d:metric=l2:log=1", r.Dimension)
	if tikverr.IsErrNotFound(err) {
		if err = tx.Set(key, []byte(base+dataLogSchemaSuffix)); err != nil {
			return err
		}
		return tx.Commit(ctx)
	}
	if err != nil {
		return err
	}
	version := strings.TrimSuffix(string(stored), dataLogSchemaSuffix)
	switch version {
	case fmt.Sprintf("v1:dimension=%d:metric=l2", r.Dimension):
		version = base
	case base,
		fmt.Sprintf("v3:dimension=%d:metric=l2:partition-layout=1", r.Dimension),
		fmt.Sprintf("v4:dimension=%d:metric=l2:cluster=1", r.Dimension),
		fmt.Sprintf("v5:dimension=%d:metric=l2:cluster-master=1", r.Dimension),
		fmt.Sprintf("v6:dimension=%d:metric=l2:replicas=2", r.Dimension),
		fmt.Sprintf("v7:dimension=%d:metric=l2:load=1", r.Dimension),
		fmt.Sprintf("v8:dimension=%d:metric=l2:replicas=2:tasks=1", r.Dimension),
		fmt.Sprintf("v9:dimension=%d:metric=l2:load=1:tasks=1", r.Dimension):
	default:
		return errors.New("collection schema mismatch")
	}
	if string(stored) == version+dataLogSchemaSuffix {
		return nil
	}
	// Verify and retire the old counter atomically with the schema upgrade.
	legacyKey := []byte(r.Prefix + "log-head")
	raw, err := tx.Get(ctx, legacyKey)
	if err == nil {
		var legacy uint64
		if err = json.Unmarshal(raw, &legacy); err != nil {
			return err
		}
		head, err := r.logHead(ctx, tx)
		if err != nil {
			return err
		}
		if legacy != head {
			return fmt.Errorf("legacy data log head %d disagrees with retained tail %d", legacy, head)
		}
		if err = tx.Delete(legacyKey); err != nil {
			return err
		}
	} else if !tikverr.IsErrNotFound(err) {
		return err
	}
	if err = tx.Set(key, []byte(version+dataLogSchemaSuffix)); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (r *Repository) key(kind, id string) []byte {
	prefix := r.Prefix
	if kind == "request" && r.packed == nil && r.collectionPrefix != "" && !r.partitionDomains {
		prefix = r.collectionPrefix
	}
	return []byte(prefix + kind + "/" + hex.EncodeToString([]byte(id)))
}
func readRecord(ctx context.Context, tx transactionAPI, key []byte) (Record, error) {
	b, err := tx.Get(ctx, key)
	if tikverr.IsErrNotFound(err) {
		return Record{}, ErrNotFound
	}
	if err != nil {
		return Record{}, err
	}
	var rec Record
	err = decodeRecord(b, &rec)
	return rec, err
}
func (r *Repository) Get(ctx context.Context, id string) (Record, error) {
	if r.usesRawShardData() {
		snapshot, err := r.raw.snapshot(ctx, r.Prefix)
		if err != nil {
			return Record{}, err
		}
		record, found, err := snapshot.record(id)
		if err != nil {
			return Record{}, err
		}
		if !found {
			return Record{}, ErrNotFound
		}
		return cloneRecord(record), nil
	}
	tx, e := r.begin()
	if e != nil {
		return Record{}, e
	}
	defer tx.Rollback()
	return readRecord(ctx, tx, r.key("record", id))
}
func (r *Repository) Mutate(ctx context.Context, id string, m Mutation, deleted bool) (Record, error) {
	if r.localMutations != nil {
		group, err := r.localMutations.group(r)
		if err != nil {
			return Record{}, err
		}
		return group.mutate(ctx, id, m, deleted)
	}
	for attempt := 0; ; attempt++ {
		rec, err := r.mutateOnce(ctx, id, m, deleted)
		// Only a definite write conflict is retried. Unknown commits retain the request ID contract.
		if !tikverr.IsErrWriteConflict(err) || attempt >= 15 {
			return rec, err
		}
		timer := time.NewTimer(time.Duration(min(attempt+1, 10)) * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return Record{}, ctx.Err()
		case <-timer.C:
		}
	}
}

func (r *Repository) MutateBatch(ctx context.Context, items []BatchMutationItem) []BatchMutationResult {
	if len(items) == 0 {
		return nil
	}
	if r.localMutations != nil {
		group, err := r.localMutations.group(r)
		if err != nil {
			out := make([]BatchMutationResult, len(items))
			for i := range out {
				out[i].Err = err
			}
			return out
		}
		return group.mutateBatch(ctx, items)
	}
	out := make([]BatchMutationResult, len(items))
	for i, item := range items {
		out[i].Record, out[i].Err = r.Mutate(ctx, item.ID, item.Mutation, item.Deleted)
	}
	return out
}

type preparedMutation struct {
	id       string
	mutation Mutation
	deleted  bool
	digest   string
	size     int
}

func (r *Repository) prepareMutation(id string, m Mutation, deleted bool) (preparedMutation, error) {
	if id == "" || len(id) > 256 || m.RequestID == "" || len(m.RequestID) > 256 {
		return preparedMutation{}, errors.New("id and request_id required, at most 256 bytes")
	}
	if !deleted {
		if err := ValidateVector(m.Vector, r.Dimension); err != nil {
			return preparedMutation{}, err
		}
	}
	digest, size, err := fastMutationDigest(id, m, deleted)
	if err != nil {
		return preparedMutation{}, err
	}
	if size > dispatchBytes-1024 {
		return preparedMutation{}, errors.New("mutation exceeds dispatch byte budget")
	}
	return preparedMutation{id: id, mutation: m, deleted: deleted, digest: digest, size: size}, nil
}

func (r *Repository) mutateOnce(ctx context.Context, id string, m Mutation, deleted bool) (Record, error) {
	q, err := r.prepareMutation(id, m, deleted)
	if err != nil {
		return Record{}, err
	}
	tx, err := r.begin()
	if err != nil {
		return Record{}, err
	}
	defer tx.Rollback()
	var tail appendCursor
	rec, changed, err := r.mutateIn(ctx, tx, q, &tail)
	if err != nil || !changed {
		return rec, err
	}
	if err = tx.Commit(ctx); err != nil {
		if tikverr.IsErrWriteConflict(err) {
			return Record{}, err // Definite rejection; no unknown commit to resolve.
		}
		return Record{}, fmt.Errorf("commit not confirmed; retry same request_id: %w", err)
	}
	return rec, nil
}

type appendCursor struct {
	lsn   uint64
	known bool
}

// Reuse the exact serialized record for both envelopes. Re-encoding a
// high-dimensional vector three times holds up every write in the group.
// Non-numeric fields always go through encoding/json, including routing IDs.
func mutationEnvelopes(record []byte, digest string, sequence uint64, previous IndexPartitionID) ([]byte, []byte) {
	d, _ := json.Marshal(digest)
	ack := make([]byte, 0, len(record)+len(d)+24)
	ack = append(ack, `{"digest":`...)
	ack = append(ack, d...)
	ack = append(ack, `,"record":`...)
	ack = append(ack, record...)
	ack = append(ack, '}')
	event := make([]byte, 0, len(record)+len(previous)+72)
	event = append(event, `{"sequence":`...)
	event = strconv.AppendUint(event, sequence, 10)
	event = append(event, `,"record":`...)
	event = append(event, record...)
	if previous != "" {
		index, _ := json.Marshal(previous)
		event = append(event, `,"previous_index":`...)
		event = append(event, index...)
	}
	return ack, append(event, '}')
}

// Semantic conflicts are detected before any Set, so a group can reject one
// request without dropping unrelated valid requests. Storage errors abort it.
func (r *Repository) mutateIn(ctx context.Context, tx transactionAPI, q preparedMutation, tail *appendCursor) (Record, bool, error) {
	id, m, digest := q.id, q.mutation, q.digest
	reqKey := r.key("request", m.RequestID)
	b, e := tx.Get(ctx, reqKey)
	if e == nil {
		var old receipt
		if e = decodeReceipt(b, &old); e != nil {
			return Record{}, false, e
		}
		if old.Digest != digest {
			return Record{}, false, ErrConflict
		}
		return old.Record, false, nil
	}
	if !tikverr.IsErrNotFound(e) {
		return Record{}, false, e
	}
	old, e := readRecord(ctx, tx, r.key("record", id))
	if e != nil && !errors.Is(e, ErrNotFound) {
		return Record{}, false, e
	}
	rec, e := q.nextRecord(old.Revision)
	if e != nil {
		return Record{}, false, e
	}
	encoded := encodeRecordBinary(rec)
	if !tail.known {
		tail.lsn, e = r.logHead(ctx, tx)
		if e != nil {
			return Record{}, false, e
		}
		tail.known = true
	}
	if tail.lsn == ^uint64(0) {
		return Record{}, false, errors.New("log sequence exhausted")
	}
	sequence := tail.lsn + 1
	var prevIndex IndexPartitionID
	if r.routing != nil && !rec.Deleted && !old.Deleted && old.Revision > 0 && len(old.Vector) == r.Dimension {
		if oldIdx := r.routing.target(old.Vector); oldIdx != r.routing.target(rec.Vector) {
			prevIndex = oldIdx
		}
	}
	ack, event := encodeMutationEnvelopesBinary(encoded, digest, sequence, prevIndex)
	if e = tx.Set(r.key("record", id), encoded); e != nil {
		return Record{}, false, e
	}
	if e = tx.Set(r.logKey(sequence), event); e != nil {
		return Record{}, false, e
	}
	if e = tx.Set(reqKey, ack); e != nil {
		return Record{}, false, e
	}
	tail.lsn = sequence
	return rec, true, nil
}

func (q preparedMutation) nextRecord(revision uint64) (Record, error) {
	m := q.mutation
	if m.ExpectedRevision != nil && *m.ExpectedRevision != revision {
		return Record{}, ErrConflict
	}
	if revision == ^uint64(0) {
		return Record{}, errors.New("record revision exhausted")
	}
	record := Record{ID: q.id, Revision: revision + 1, Deleted: q.deleted}
	if !q.deleted {
		record.Vector, record.Payload = m.Vector, m.Payload
	}
	return record, nil
}
func (r *Repository) Scan(ctx context.Context, kind string) ([]Record, error) {
	var tx dataReader
	var e error
	if kind == "record" {
		tx, e = r.beginDataRead(ctx)
	} else {
		tx, e = r.begin()
	}
	if e != nil {
		return nil, e
	}
	defer tx.Rollback()
	return r.scanTxn(ctx, tx, kind)
}
func (r *Repository) scanTxn(ctx context.Context, tx dataReader, kind string) ([]Record, error) {
	var e error
	prefix := r.Prefix + kind + "/"
	it, e := tx.Iter([]byte(prefix), []byte(r.Prefix+kind+"0"))
	if e != nil {
		return nil, e
	}
	defer it.Close()
	records := []Record{}
	for it.Valid() {
		if e = ctx.Err(); e != nil {
			return nil, e
		}
		limit := r.scanLimit
		if limit == 0 {
			limit = 100000
		}
		if len(records) >= limit {
			return nil, errors.New("prototype scan limit reached; no partial view published")
		}
		var rec Record
		if e = decodeRecord(it.Value(), &rec); e != nil {
			return nil, e
		}
		records = append(records, rec)
		if e = it.Next(); e != nil {
			return nil, e
		}
	}
	return records, nil
}

type Manifest struct {
	Partitions map[string]Manifest `json:"partitions,omitempty"`
	LogVersion int                 `json:"log_version,omitempty"`
	Offset     uint64              `json:"offset,omitempty"`
	Format     string              `json:"format,omitempty"`
	Generation string              `json:"generation"`
	Key        string              `json:"key"`
	SHA256     string              `json:"sha256"`
	Size       int64               `json:"size"`
	Dimension  int                 `json:"dimension"`
}

func (r *Repository) Manifest(ctx context.Context) (*Manifest, error) {
	tx, e := r.begin()
	if e != nil {
		return nil, e
	}
	defer tx.Rollback()
	b, e := tx.Get(ctx, []byte(r.Namespace()+"manifest"))
	if tikverr.IsErrNotFound(e) {
		return nil, nil
	}
	if e != nil {
		return nil, e
	}
	var m Manifest
	e = json.Unmarshal(b, &m)
	return &m, e
}
func (r *Repository) Publish(ctx context.Context, expected string, m Manifest) error {
	tx, e := r.begin()
	if e != nil {
		return e
	}
	defer tx.Rollback()
	if r.Fence != nil {
		if e = r.Fence(ctx, tx); e != nil {
			return e
		}
	}
	key := []byte(r.Namespace() + "manifest")
	b, e := tx.Get(ctx, key)
	actual := ""
	if e == nil {
		var old Manifest
		if e = json.Unmarshal(b, &old); e != nil {
			return e
		}
		actual = old.Generation
		if old.LogVersion == LogVersion && (m.LogVersion != LogVersion || m.Offset < old.Offset) {
			return ErrConflict
		}
	} else if !tikverr.IsErrNotFound(e) {
		return e
	}
	if actual != expected {
		return ErrConflict
	}
	if m.LogVersion != 0 {
		head, err := r.logHead(ctx, tx)
		if err != nil {
			return err
		}
		floor, err := r.readCounter(ctx, tx, "log-floor")
		if err != nil {
			return err
		}
		if m.LogVersion != LogVersion || m.Offset > head || m.Offset < floor || (m.Format != graphFormat && !(r.DataSnapshots && m.Format == "data-records-v1")) {
			return errors.New("invalid checkpoint cursor")
		}
	}
	b, e = json.Marshal(m)
	if e != nil {
		return e
	}
	if e = tx.Set(key, b); e != nil {
		return e
	}
	return tx.Commit(ctx)
}

type iteratorAPI interface {
	Valid() bool
	Value() []byte
	Key() []byte
	Next() error
	Close()
}
type dataReader interface {
	Get(context.Context, []byte) ([]byte, error)
	Iter([]byte, []byte) (iteratorAPI, error)
	FirstKey(context.Context, []byte, []byte) ([]byte, error)
	LastKey(context.Context, []byte, []byte) ([]byte, error)
	Rollback() error
}

type transactionAPI interface {
	dataReader
	StartTS() uint64
	Set([]byte, []byte) error
	Delete([]byte) error
	Commit(context.Context) error
	// Last reads the last persisted pair in [start, end) at this snapshot.
	// It does not scan the prefix or include this transaction's pending writes.
	Last(context.Context, []byte, []byte) ([]byte, []byte, error)
}
type tikvTransaction struct{ *transaction.KVTxn }

func (t tikvTransaction) Iter(start, end []byte) (iteratorAPI, error) {
	return t.KVTxn.Iter(start, end)
}
