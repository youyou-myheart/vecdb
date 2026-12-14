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
	"sync"
	"time"

	"example.com/vector-storage/internal/blobstate"
	"github.com/google/uuid"
	fstore "github.com/youyou-myheart/FStore/bindings/go"
)

// vecdb objects have unique immutable keys. An upload intent is durable before
// Blob creation; a pointer becomes visible only after Freeze/Finalize persists
// its entire length. GC intents survive crashes and ambiguous Create/Delete.
type fstoreObject struct {
	Name, State, SHA256, Token string
	Size                       int64
	Seq                        uint64
}
type fstoreBlobs struct {
	client  *fstore.Client
	group   *fstoreJournalGroup
	bucket  string
	block   int
	cancel  context.CancelFunc
	done    chan struct{}
	once    sync.Once
	gcAfter []byte // owned by the collector goroutine
}

func newFStoreBlobs(c *fstore.Client, bucket string, block int, node *blobstate.Node) *fstoreBlobs {
	ctx, cancel := context.WithCancel(context.Background())
	b := &fstoreBlobs{client: c, group: &fstoreJournalGroup{node: node, client: c, domain: "vecdb-objects-v1/" + bucket}, bucket: bucket, block: block, cancel: cancel, done: make(chan struct{})}
	go func() {
		defer close(b.done)
		timer := time.NewTicker(time.Second)
		defer timer.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-timer.C:
				_ = b.collect(ctx)
			}
		}
	}()
	return b
}
func (b *fstoreBlobs) close() { b.once.Do(func() { b.cancel(); <-b.done }) }
func (b *fstoreBlobs) check(bucket string) error {
	if bucket != b.bucket {
		return errors.New("FStore object bucket mismatch")
	}
	return nil
}
func (b *fstoreBlobs) Exists(ctx context.Context, bucket string) (bool, error) {
	return true, b.check(bucket)
}
func (b *fstoreBlobs) Create(ctx context.Context, bucket string) error { return b.check(bucket) }
func objectIndex(key string) []byte                                    { return []byte("objects/" + key) }
func (b *fstoreBlobs) name(key string) string {
	sum := sha256.Sum256([]byte(b.bucket + "\x00" + key))
	return "vecdb-object-" + hex.EncodeToString(sum[:])
}
func missingFStore(err error) bool {
	var fe *fstore.Error
	return errors.As(err, &fe) && fe.Category == 3 && fe.Code == 2
}
func (b *fstoreBlobs) entry(ctx context.Context, key string) (fstoreObject, []byte, bool, error) {
	raw, found, err := b.group.Get(ctx, objectIndex(key))
	var v fstoreObject
	if err == nil && found {
		err = json.Unmarshal(raw, &v)
	}
	return v, raw, found, err
}
func (b *fstoreBlobs) Put(ctx context.Context, bucket, key string, data []byte) error {
	return b.PutReader(ctx, bucket, key, bytes.NewReader(data), int64(len(data)))
}
func (b *fstoreBlobs) PutReader(ctx context.Context, bucket, key string, r io.Reader, size int64) (err error) {
	if err = b.check(bucket); err != nil {
		return err
	}
	if key == "" || size < 0 {
		return errors.New("invalid immutable object")
	}
	old, _, exists, err := b.entry(ctx, key)
	if err != nil {
		return err
	}
	if exists {
		if old.State != "ready" || old.Size != size {
			return ErrConflict
		}
		h := sha256.New()
		n, e := io.Copy(h, io.LimitReader(r, size+1))
		if e != nil {
			return e
		}
		if n != size || hex.EncodeToString(h.Sum(nil)) != old.SHA256 {
			return ErrConflict
		}
		return nil
	}
	intent := fstoreObject{Name: b.name(key), State: "uploading", Size: size, Token: uuid.NewString()}
	raw, _ := json.Marshal(intent)
	absent := false
	compares := []fstore.Compare{{Key: objectIndex(key), Exists: &absent}}
	// DeletePrefix fences future uploads before enumerating existing objects.
	// This check is atomic with recording the intent, including in-flight writers.
	for i := range key {
		if key[i] == '/' {
			compares = append(compares, fstore.Compare{Key: []byte("closed/" + key[:i+1]), Exists: &absent})
		}
	}
	v, err := b.group.ConditionalWrite(ctx, uuid.NewString(), compares, []fstore.Mutation{{Key: objectIndex(key), Value: raw}}, nil)
	if err != nil {
		return err
	}
	if !v.Matched {
		return ErrConflict
	}
	// On a failed upload leave a durable deletion intent. If even that RPC is
	// unavailable, the upload remains discoverable under its object prefix.
	defer func() {
		if err != nil {
			cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = b.Delete(cleanup, bucket, key)
		}
	}()
	// BlobWriter materializes chunks on the first non-empty append. An empty
	// object needs only an atomic pointer; do not invent a frozen empty replica.
	if size == 0 {
		var extra [1]byte
		if n, e := io.ReadFull(r, extra[:]); n != 0 || e != io.EOF {
			return errors.New("object length differs from declared size")
		}
		empty := sha256.Sum256(nil)
		intent.State = "ready"
		intent.SHA256 = hex.EncodeToString(empty[:])
		ready, _ := json.Marshal(intent)
		v, err = b.group.ConditionalWrite(ctx, uuid.NewString(), []fstore.Compare{{Key: objectIndex(key), Value: raw, CompareValue: true}}, []fstore.Mutation{{Key: objectIndex(key), Value: ready}}, nil)
		if err != nil {
			return err
		}
		if !v.Matched {
			return ErrConflict
		}
		return nil
	}
	w, err := b.client.CreateBlob(ctx, intent.Name, intent.Token)
	if err != nil {
		return err
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = w.Release(cleanup)
	}()
	h := sha256.New()
	buf := make([]byte, b.block)
	remaining := size
	for remaining > 0 {
		n := int64(len(buf))
		if n > remaining {
			n = remaining
		}
		if _, err = io.ReadFull(r, buf[:n]); err != nil {
			return err
		}
		h.Write(buf[:n])
		if _, err = w.Append(ctx, buf[:n]); err != nil {
			return err
		}
		remaining -= n
	}
	var extra [1]byte
	if n, e := io.ReadFull(r, extra[:]); n != 0 || e != io.EOF {
		return errors.New("object length differs from declared size")
	}
	if err = w.Close(ctx); err != nil {
		return err
	}
	final, err := b.client.FinalizeBlob(ctx, w.SeqID())
	if err != nil {
		return err
	}
	if !final.Finalized || final.FreezePending || final.Length != uint64(size) {
		return errors.New("Blob finalization did not confirm exact object length")
	}
	intent.State, intent.Seq, intent.SHA256 = "ready", w.SeqID(), hex.EncodeToString(h.Sum(nil))
	ready, _ := json.Marshal(intent)
	v, err = b.group.ConditionalWrite(ctx, uuid.NewString(), []fstore.Compare{{Key: objectIndex(key), Value: raw, CompareValue: true}}, []fstore.Mutation{{Key: objectIndex(key), Value: ready}}, nil)
	if err != nil {
		return err
	}
	if !v.Matched {
		return ErrConflict
	}
	return nil
}
func (b *fstoreBlobs) Get(ctx context.Context, bucket, key string) (io.ReadCloser, error) {
	if err := b.check(bucket); err != nil {
		return nil, err
	}
	v, _, found, err := b.entry(ctx, key)
	if err != nil {
		return nil, err
	}
	if !found || v.State != "ready" {
		return nil, ErrNotFound
	}
	if v.Size == 0 && v.Seq == 0 {
		return io.NopCloser(bytes.NewReader(nil)), nil
	}
	stat, err := b.client.Do(ctx, fstore.Request{Op: fstore.BlobGet, SeqID: v.Seq})
	if err != nil {
		return nil, err
	}
	if !stat.Finalized || stat.FreezePending || stat.Length != uint64(v.Size) {
		return nil, errors.New("invalid finalized Blob metadata")
	}
	chunks, err := b.client.ListBlobChunks(ctx, v.Seq)
	if err != nil {
		return nil, err
	}
	var total uint64
	for _, c := range chunks {
		if c.Flags&1 == 0 || c.Flags&2 != 0 {
			return nil, errors.New("object has an unfrozen extent")
		}
		total += c.Length
	}
	if total != uint64(v.Size) {
		return nil, errors.New("object extent lengths mismatch")
	}
	return &fstoreObjectReader{ctx: ctx, b: b, chunks: chunks}, nil
}

type fstoreObjectReader struct {
	ctx    context.Context
	b      *fstoreBlobs
	chunks []fstore.Entry
	i      int
	offset uint64
	closed bool
}

func (r *fstoreObjectReader) Close() error { r.closed = true; return nil }
func (r *fstoreObjectReader) Read(p []byte) (int, error) {
	if r.closed {
		return 0, errors.New("object reader closed")
	}
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	if len(p) == 0 {
		return 0, nil
	}
	for r.i < len(r.chunks) && r.offset == r.chunks[r.i].Length {
		r.i++
		r.offset = 0
	}
	if r.i == len(r.chunks) {
		return 0, io.EOF
	}
	c := r.chunks[r.i]
	n := min(uint64(len(p)), c.Length-r.offset, uint64(r.b.block))
	v, err := r.b.client.ReadChunk(r.ctx, c.Key, r.offset, n)
	if err != nil {
		return 0, err
	}
	if uint64(len(v)) != n {
		// Only EOF at the recorded logical end may denote an incomplete
		// last journal frame. A short RPC within an extent is a read error.
		return 0, fmt.Errorf("short Blob read at offset %d: got %d of %d bytes: %w", r.offset, len(v), n, io.ErrUnexpectedEOF)
	}
	copy(p, v)
	r.offset += n
	return len(v), nil
}
func (b *fstoreBlobs) Delete(ctx context.Context, bucket, key string) error {
	if err := b.check(bucket); err != nil {
		return err
	}
	for attempt := 0; attempt < 8; attempt++ {
		v, raw, found, err := b.entry(ctx, key)
		if err != nil {
			return err
		}
		if !found {
			return nil
		}
		if v.State == "deleting" {
			return b.deleteBlob(ctx, v)
		}
		v.State = "deleting"
		next, _ := json.Marshal(v)
		q, err := b.group.ConditionalWrite(ctx, uuid.NewString(), []fstore.Compare{{Key: objectIndex(key), Value: raw, CompareValue: true}}, []fstore.Mutation{{Key: objectIndex(key), Value: next}, {Key: []byte("gc/" + v.Name), Value: next}}, nil)
		if err != nil {
			return err
		}
		if !q.Matched {
			continue
		}
		return b.deleteBlob(ctx, v)
	}
	return ErrConflict
}
func (b *fstoreBlobs) deleteBlob(ctx context.Context, v fstoreObject) error {
	if v.Size == 0 && v.Seq == 0 {
		_, err := b.group.Write(ctx, uuid.NewString(), []fstore.Mutation{{Key: []byte("gc/" + v.Name), Delete: true}})
		return err
	}
	if v.Seq == 0 {
		stat, err := b.client.Do(ctx, fstore.Request{Op: fstore.BlobGet, Key: []byte(v.Name)})
		if missingFStore(err) {
			return nil
		} // Keep GC intent: Create could still complete.
		if err != nil {
			// Deleted Blob is no longer in the live catalog. A prior DeleteBlob
			// already owns durable physical cleanup; retaining this intent is safe.
			return err
		}
		v.Seq = stat.SeqID
		// Resolve and persist the ID BEFORE deleting the live Blob catalog entry.
		// Otherwise a crash after DeleteBlob would lose the only way to resume GC.
		raw, _ := json.Marshal(v)
		if _, err = b.group.Write(ctx, uuid.NewString(), []fstore.Mutation{{Key: []byte("gc/" + v.Name), Value: raw}}); err != nil {
			return err
		}
	}
	if _, err := b.client.DeleteBlob(ctx, v.Seq); err != nil {
		return err
	}
	_, err := b.group.Write(ctx, uuid.NewString(), []fstore.Mutation{{Key: []byte("gc/" + v.Name), Delete: true}})
	return err
}
func (b *fstoreBlobs) collect(ctx context.Context) error {
	page, err := b.group.Do(ctx, fstore.Request{Op: fstore.Scan, Key: []byte("gc/"), Limit: 128, After: b.gcAfter, HasAfter: len(b.gcAfter) != 0})
	if err != nil {
		return err
	}
	if page.More && len(page.Entries) > 0 {
		b.gcAfter = bytes.Clone(page.Entries[len(page.Entries)-1].Key)
	} else {
		b.gcAfter = nil
	}
	var firstError error
	for _, row := range page.Entries {
		var v fstoreObject
		if err = json.Unmarshal(row.Value, &v); err != nil {
			if firstError == nil {
				firstError = err
			}
			continue
		}
		if err = b.deleteBlob(ctx, v); err != nil {
			if firstError == nil {
				firstError = err
			}
		}
	}
	return firstError
}

// DeletePrefix is used by collection cleanup. Each immutable object gets its
// own durable GC intent; no transaction spans Catalog, KV and Blob data.
func (b *fstoreBlobs) DeletePrefix(ctx context.Context, bucket, prefix string) error {
	if err := b.check(bucket); err != nil {
		return err
	}
	if prefix == "" || prefix[len(prefix)-1] != '/' {
		return errors.New("object cleanup requires a directory prefix")
	}
	if _, err := b.group.Write(ctx, uuid.NewString(), []fstore.Mutation{{Key: []byte("closed/" + prefix), Value: []byte("1")}}); err != nil {
		return err
	}
	var after []byte
	for {
		// The prefix is fenced and object keys are permanent tombstones. Seek
		// pagination is safe while individual objects transition to deleting.
		page, err := b.group.Do(ctx, fstore.Request{Op: fstore.Scan, Key: objectIndex(prefix), Limit: 128, After: after, HasAfter: len(after) != 0})
		if err != nil {
			return err
		}
		for _, row := range page.Entries {
			if err = b.Delete(ctx, bucket, string(bytes.TrimPrefix(row.Key, []byte("objects/")))); err != nil {
				return fmt.Errorf("delete object: %w", err)
			}
		}
		if !page.More {
			return nil
		}
		after = bytes.Clone(page.Entries[len(page.Entries)-1].Key)
	}
}
