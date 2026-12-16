//go:build fstore

package vector

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	tikverr "github.com/tikv/client-go/v2/error"
	fstore "github.com/youyou-myheart/FStore/bindings/go"
)

func openTestFStore(t *testing.T, namespace string) (*Repository, *Objects) {
	t.Helper()
	master := os.Getenv("FSTORE_TEST_MASTER")
	if master == "" {
		t.Skip("FSTORE_TEST_MASTER is unset; run scripts/fstore-onebox.py")
	}
	r, o, e := OpenFStore(FStoreOptions{Master: master, Pool: "vecdb", Bucket: "vecdb-tests", Timeout: 5 * time.Second}, namespace, 2)
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() {
		if e := r.Close(); e != nil {
			t.Error(e)
		}
	})
	return r, o
}
func mustTx(t *testing.T, r *Repository) transactionAPI {
	t.Helper()
	tx, e := r.begin()
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() { tx.Rollback() })
	return tx
}
func mustSet(t *testing.T, tx transactionAPI, k, v []byte) {
	t.Helper()
	if e := tx.Set(k, v); e != nil {
		t.Fatal(e)
	}
}
func mustCommit(t *testing.T, tx transactionAPI) {
	t.Helper()
	if e := tx.Commit(context.Background()); e != nil {
		t.Fatal(e)
	}
}

func TestFStoreTransactions(t *testing.T) {
	r, _ := openTestFStore(t, "tx/"+uuid.NewString())
	ctx := context.Background()
	key := func(s string) []byte { return []byte(r.Prefix + s) }
	t.Run("point CAS and read atomicity", func(t *testing.T) {
		a, b := mustTx(t, r), mustTx(t, r)
		if _, e := a.Get(ctx, key("x")); !tikverr.IsErrNotFound(e) {
			t.Fatal(e)
		}
		if _, e := b.Get(ctx, key("x")); !tikverr.IsErrNotFound(e) {
			t.Fatal(e)
		}
		mustSet(t, a, key("x"), []byte{0, 1, 255})
		mustSet(t, a, key("head"), []byte("1"))
		mustCommit(t, a)
		if _, e := b.Get(ctx, key("head")); !tikverr.IsErrWriteConflict(e) {
			t.Fatalf("mixed snapshot: %v", e)
		}
		mustSet(t, b, key("x"), []byte("loser"))
		if e := b.Commit(ctx); !tikverr.IsErrWriteConflict(e) {
			t.Fatal(e)
		}
		c := mustTx(t, r)
		v, e := c.Get(ctx, key("x"))
		if e != nil || !bytes.Equal(v, []byte{0, 1, 255}) {
			t.Fatal(v, e)
		}
	})
	t.Run("range phantom", func(t *testing.T) {
		a := mustTx(t, r)
		it, e := a.Iter(key("phantom/"), key("phantom0"))
		if e != nil {
			t.Fatal(e)
		}
		if it.Valid() {
			t.Fatal("range not empty")
		}
		it.Close()
		b := mustTx(t, r)
		mustSet(t, b, key("phantom/a"), []byte("new"))
		mustCommit(t, b)
		mustSet(t, a, key("derived-count"), []byte("0"))
		if e = a.Commit(ctx); !tikverr.IsErrWriteConflict(e) {
			t.Fatal("phantom committed", e)
		}
	})
	t.Run("pagination binary and overlay", func(t *testing.T) {
		tx := mustTx(t, r)
		for i := 0; i < 300; i++ {
			mustSet(t, tx, key(fmt.Sprintf("scan/%03d", i)), []byte{byte(i), 0})
		}
		mustCommit(t, tx)
		tx = mustTx(t, r)
		mustSet(t, tx, key("scan/050"), []byte("updated"))
		if e := tx.Delete(key("scan/051")); e != nil {
			t.Fatal(e)
		}
		mustSet(t, tx, key("scan/999"), []byte("pending"))
		last, _, e := tx.Last(ctx, key("scan/"), key("scan0"))
		if e != nil || string(last) != string(key("scan/299")) {
			t.Fatal(string(last), e)
		}
		it, e := tx.Iter(key("scan/"), key("scan0"))
		if e != nil {
			t.Fatal(e)
		}
		defer it.Close()
		n := 0
		previous := ""
		for it.Valid() {
			if string(it.Key()) <= previous {
				t.Fatal("unordered iterator")
			}
			previous = string(it.Key())
			n++
			if e = it.Next(); e != nil {
				t.Fatal(e)
			}
		}
		if n != 300 || previous != string(key("scan/999")) {
			t.Fatal(n, previous)
		}
		tx.Rollback()
		tx = mustTx(t, r)
		it, e = tx.Iter(key("scan/"), key("scan0"))
		if e != nil {
			t.Fatal(e)
		}
		defer it.Close()
		other := mustTx(t, r)
		mustSet(t, other, key("scan/301"), []byte("changed"))
		mustCommit(t, other)
		for j := 0; j < 128 && it.Valid(); j++ {
			e = it.Next()
			if e != nil {
				break
			}
		}
		if !tikverr.IsErrWriteConflict(e) {
			t.Fatalf("mixed pagination: %v", e)
		}
	})
	t.Run("route isolation and reject cross route", func(t *testing.T) {
		a, b := mustTx(t, r), mustTx(t, r)
		ka, kb := key("tenants/t/a/one"), key("tenants/t/b/two")
		mustSet(t, a, ka, []byte("a"))
		mustSet(t, b, kb, []byte("b"))
		mustCommit(t, a)
		mustCommit(t, b)
		x := mustTx(t, r)
		mustSet(t, x, ka, []byte("unsafe"))
		if e := x.Set(kb, []byte("unsafe")); !errors.Is(e, ErrCrossRoute) {
			t.Fatal(e)
		}
		if e := x.Commit(ctx); !errors.Is(e, ErrCrossRoute) {
			t.Fatal("partial cross-route commit", e)
		}
		x.Rollback()
		shards := map[uint32]bool{}
		for i := 0; i < 32 && len(shards) < 2; i++ {
			tx := mustTx(t, r).(*fstoreTransaction)
			if e := tx.selectGroup(ctx, key(fmt.Sprintf("tenants/t/c%d/k", i))); e != nil {
				t.Fatal(e)
			}
			shard, e := tx.group.Shard(ctx)
			if e != nil {
				t.Fatal(e)
			}
			shards[shard] = true
		}
		if len(shards) < 2 {
			t.Fatalf("collections did not use both Shards: %v", shards)
		}
	})
	t.Run("concurrent ExpectedRevision and receipt", func(t *testing.T) {
		zero := uint64(0)
		var wg sync.WaitGroup
		results := make(chan error, 8)
		for i := 0; i < 8; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				_, e := r.Mutate(ctx, "race", Mutation{RequestID: fmt.Sprint(i), Vector: []float64{1, 2}, ExpectedRevision: &zero}, false)
				results <- e
			}(i)
		}
		wg.Wait()
		close(results)
		won := 0
		for e := range results {
			if e == nil {
				won++
			} else if !errors.Is(e, ErrConflict) && !tikverr.IsErrWriteConflict(e) {
				t.Fatal(e)
			}
		}
		if won != 1 {
			t.Fatal("CAS winners", won)
		}
		m := Mutation{RequestID: "receipt", Vector: []float64{3, 4}}
		a, e := r.Mutate(ctx, "idempotent", m, false)
		if e != nil {
			t.Fatal(e)
		}
		b, e := r.Mutate(ctx, "idempotent", m, false)
		if e != nil || a.Revision != b.Revision {
			t.Fatal(a, b, e)
		}
	})
	t.Run("cancelled commit", func(t *testing.T) {
		tx := mustTx(t, r)
		mustSet(t, tx, key("cancel"), []byte("no"))
		c, cancel := context.WithCancel(ctx)
		cancel()
		if e := tx.Commit(c); !errors.Is(e, context.Canceled) {
			t.Fatal(e)
		}
		tx = mustTx(t, r)
		if _, e := tx.Get(ctx, key("cancel")); !tikverr.IsErrNotFound(e) {
			t.Fatal(e)
		}
	})
}

func TestFStoreObjects(t *testing.T) {
	_, o := openTestFStore(t, "objects/"+uuid.NewString())
	ctx := context.Background()
	if e := o.Ensure(ctx); e != nil {
		t.Fatal(e)
	}
	b := o.Client.(*fstoreBlobs)
	prefix := "object-test/" + uuid.NewString() + "/"
	for _, size := range []int{0, 1, 65536, 65537, 3*65536 + 17} {
		key := fmt.Sprintf("%s%d", prefix, size)
		data := bytes.Repeat([]byte{0, 1, 2, 255, 4}, (size+4)/5)[:size]
		if e := b.PutReader(ctx, o.Bucket, key, bytes.NewReader(data), int64(size)); e != nil {
			t.Fatalf("put %d: %v", size, e)
		}
		r, e := b.Get(ctx, o.Bucket, key)
		if e != nil {
			t.Fatal(e)
		}
		got, e := io.ReadAll(r)
		r.Close()
		if e != nil || !bytes.Equal(data, got) {
			t.Fatal("read mismatch", size, e)
		}
		if e = b.Put(ctx, o.Bucket, key, data); e != nil {
			t.Fatal("same immutable upload", e)
		}
		if e = b.Put(ctx, o.Bucket, key, []byte("different")); !errors.Is(e, ErrConflict) {
			t.Fatal("overwrite allowed", e)
		}
	}
	if e := b.DeletePrefix(ctx, o.Bucket, prefix); e != nil {
		t.Fatal(e)
	}
	if _, e := b.Get(ctx, o.Bucket, prefix+"65537"); !errors.Is(e, ErrNotFound) {
		t.Fatal("deleted object visible", e)
	}
	if e := b.Put(ctx, o.Bucket, prefix+"late", []byte("no")); !errors.Is(e, ErrConflict) {
		t.Fatal("upload into deleted prefix", e)
	}
	short := "short/" + uuid.NewString()
	if e := b.PutReader(ctx, o.Bucket, short, bytes.NewReader([]byte("short")), 65537); e == nil {
		t.Fatal("accepted short object")
	}
	entry, _, found, e := b.entry(ctx, short)
	if e != nil || !found || entry.State != "deleting" {
		t.Fatal("failed upload lost GC intent", entry, e)
	}
}

func TestFStoreClusterCapabilities(t *testing.T) {
	r, o := openTestFStore(t, "cluster/"+uuid.NewString())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	routing, e := NewDynamicRouting(MetricL2, [][]float64{{1, 0}, {0, 1}})
	if e != nil {
		t.Fatal(e)
	}
	c, e := OpenClusterService(ctx, r, o, 2, ClusterConfig{NodeID: "master", Roles: RoleMaster, AdvertiseURL: "http://127.0.0.1:1", Token: "fstore-test-token", LeaseTTL: 3 * time.Second, Routing: routing, Replicas: 2, IndexReplication: "graph"})
	if e != nil {
		t.Fatal(e)
	}
	defer c.Close()
	if c.localOwnerLeases || c.cachedRouting || c.coordinator.leaseReads || c.coordinator.holdReleasedLeases || c.root.raw != nil || c.root.packed != nil {
		t.Fatal("FStore enabled a TiKV-only timestamp or RawKV optimization")
	}
}

func TestFStoreMultiTenantRecovery(t *testing.T) {
	r, o := openTestFStore(t, "recovery/"+uuid.NewString())
	verifyMultiTenantRecovery(t, r, o)
}

func TestFStoreFencing(t *testing.T) {
	r, _ := openTestFStore(t, "fence/"+uuid.NewString())
	ctx := context.Background()
	c := &Coordinator{root: r, ttl: 6000}
	a := ClusterNode{Roles: []string{RoleWorker}, ID: "a", Session: "a1", URL: "http://a"}
	b := ClusterNode{Roles: []string{RoleWorker}, ID: "b", Session: "b1", URL: "http://b"}
	id := sourceID(0)
	if e := c.Heartbeat(ctx, a); e != nil {
		t.Fatal(e)
	}
	testAssignment(t, c, a, id)
	old, e := c.Acquire(ctx, id, a)
	if e != nil {
		t.Fatal(e)
	}
	old, e = c.Update(ctx, old, true, false)
	if e != nil {
		t.Fatal(e)
	}
	stale := mustTx(t, r)
	if e = c.Fence(old)(ctx, stale); e != nil {
		t.Fatal(e)
	}
	if _, e = c.Update(ctx, old, false, true); e != nil {
		t.Fatal(e)
	}
	if e = c.Heartbeat(ctx, b); e != nil {
		t.Fatal(e)
	}
	testAssignment(t, c, b, id)
	next, e := c.Acquire(ctx, id, b)
	if e != nil || next.Epoch != old.Epoch+1 {
		t.Fatal(next, e)
	}
	mustSet(t, stale, []byte(r.Prefix+"late-write"), []byte("old"))
	if e = stale.Commit(ctx); !tikverr.IsErrWriteConflict(e) {
		t.Fatal("stale writer committed", e)
	}
	if e = c.Check(ctx, old); !errors.Is(e, ErrFenced) {
		t.Fatal("stale owner read", e)
	}
}

// Invoked twice by onebox, in different OS processes, with an FMeta leader
// killed between them and an FServer unavailable during recovery.
func TestFStoreProcessRestart(t *testing.T) {
	stage := os.Getenv("VECDB_FSTORE_STAGE")
	if stage == "" {
		t.Skip("onebox staged test")
	}
	r, o := openTestFStore(t, "process-restart")
	ctx := context.Background()
	mgr, e := NewCollectionManager(r, o, nil)
	if e != nil {
		t.Fatal(e)
	}
	defer mgr.Close()
	if stage == "write" {
		if e = o.Ensure(ctx); e != nil {
			t.Fatal(e)
		}
		if _, e = mgr.CreateTenant(ctx, Tenant{ID: "restart"}); e != nil {
			t.Fatal(e)
		}
		for _, name := range []string{"live", "drop"} {
			if _, e = mgr.CreateCollection(ctx, "restart", CreateCollectionRequest{Name: name, Dimension: 2}); e != nil {
				t.Fatal(e)
			}
			for i := 0; i < 10; i++ {
				if _, e = mgr.Mutate(ctx, "restart", name, fmt.Sprint(i), Mutation{RequestID: fmt.Sprint(i), Vector: []float64{float64(i), 1}}, false); e != nil {
					t.Fatal(e)
				}
			}
			if _, e = mgr.Checkpoint(ctx, "restart", name); e != nil {
				t.Fatal(e)
			}
		}
		col, e := mgr.Catalog().DropCollection(ctx, "restart", "drop")
		if e != nil {
			t.Fatal(e)
		} // crash before cleanup
		tx := mustTx(t, r).(*fstoreTransaction)
		if e = tx.selectGroup(ctx, []byte(r.Prefix+"schema")); e != nil {
			t.Fatal(e)
		}
		shard, e := tx.group.Shard(ctx)
		if e != nil {
			t.Fatal(e)
		}
		raw, _ := json.Marshal(map[string]any{"shard": shard, "dropped": col})
		if e = os.WriteFile(filepath.Join(os.Getenv("VECDB_FSTORE_ARTIFACTS"), "scenario.json"), raw, 0600); e != nil {
			t.Fatal(e)
		}
		return
	}
	if e = mgr.Load(ctx); e != nil {
		t.Fatal(e)
	}
	rec, e := mgr.Get("restart", "live", "9")
	if e != nil || rec.Vector[0] != 9 {
		t.Fatal(rec, e)
	}
	if _, e = mgr.Get("restart", "drop", "0"); !errors.Is(e, ErrNotFound) {
		t.Fatal("drop resurrected", e)
	}
	if _, e = mgr.Mutate(ctx, "restart", "live", "next", Mutation{RequestID: "after-failure", Vector: []float64{11, 1}}, false); e != nil {
		t.Fatal(e)
	}
	tx := mustTx(t, r)
	it, e := tx.Iter([]byte(r.Prefix+"catalog/gc/"), []byte(r.Prefix+"catalog/gc0"))
	if e != nil {
		t.Fatal(e)
	}
	defer it.Close()
	if it.Valid() {
		t.Fatal("cleanup not resumed")
	}
	// Verify immutable object pointers were tombstoned, not merely hidden by Catalog.
	raw, e := os.ReadFile(filepath.Join(os.Getenv("VECDB_FSTORE_ARTIFACTS"), "scenario.json"))
	if e != nil {
		t.Fatal(e)
	}
	var info struct {
		Dropped Collection `json:"dropped"`
	}
	if e = json.Unmarshal(raw, &info); e != nil {
		t.Fatal(e)
	}
	entries, e := o.Client.(*fstoreBlobs).group.ScanAll(ctx, fstore.ScanOptions{Prefix: objectIndex(info.Dropped.NamespacePrefix)})
	if e != nil || len(entries) == 0 {
		t.Fatal(entries, e)
	}
	for _, entry := range entries {
		var obj fstoreObject
		if e = json.Unmarshal(entry.Value, &obj); e != nil || obj.State != "deleting" {
			t.Fatal(obj, e)
		}
	}
}

func TestFStoreOrdinaryMutationsConcurrentWAL(t *testing.T) {
	r, _ := openTestFStore(t, "ordinary-group/"+uuid.NewString())
	ctx := context.Background()
	const writers = 16
	const perWriter = 8
	var wg sync.WaitGroup
	errorsOut := make(chan error, writers)
	for worker := 0; worker < writers; worker++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := 0; i < perWriter; i++ {
				id := fmt.Sprintf("%d-%d", worker, i)
				rec, err := r.Mutate(ctx, id, Mutation{RequestID: id, Vector: []float64{float64(worker), float64(i)}}, false)
				if err != nil {
					errorsOut <- err
					return
				}
				if rec.Revision != 1 {
					errorsOut <- fmt.Errorf("unexpected revision: %v", rec)
					return
				}
			}
		}(worker)
	}
	wg.Wait()
	close(errorsOut)
	for err := range errorsOut {
		t.Error(err)
	}
	if t.Failed() {
		return
	}
	for worker := 0; worker < writers; worker++ {
		for i := 0; i < perWriter; i++ {
			rec, err := r.Get(ctx, fmt.Sprintf("%d-%d", worker, i))
			if err != nil || len(rec.Vector) != 2 || rec.Vector[0] != float64(worker) || rec.Vector[1] != float64(i) || rec.Revision != 1 {
				t.Fatal("acknowledged value mismatch", rec, err)
			}
		}
	}
	batch, err := r.ReadEvents(ctx, 0, 0, 256)
	if err != nil || batch.Head != writers*perWriter || len(batch.Events) != writers*perWriter {
		t.Fatal("WAL lost an acknowledged write", batch, err)
	}
	for i, event := range batch.Events {
		if event.Sequence != uint64(i+1) {
			t.Fatal("WAL hole", event)
		}
	}
	results := make(chan Record, writers)
	failures := make(chan error, writers)
	for i := 0; i < writers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rec, e := r.Mutate(ctx, "duplicate", Mutation{RequestID: "same", Vector: []float64{9, 7}}, false)
			if e != nil {
				failures <- e
			} else {
				results <- rec
			}
		}()
	}
	wg.Wait()
	close(results)
	close(failures)
	for e := range failures {
		t.Error(e)
	}
	for rec := range results {
		if rec.Revision != 1 {
			t.Error("duplicate request consumed another revision", rec)
		}
	}
	batch, err = r.ReadEvents(ctx, 0, 0, 256)
	if err != nil || batch.Head != writers*perWriter+1 {
		t.Fatal("duplicate receipt consumed another LSN", batch, err)
	}
}

func TestFStoreOrdinaryGroupCapacity(t *testing.T) {
	r, _ := openTestFStore(t, "group-capacity/"+uuid.NewString())
	ctx := context.Background()
	group, err := r.localMutations.group(r)
	if err != nil {
		t.Fatal(err)
	}
	var batch []*mutationRequest
	const count = 12
	for i := 0; i < count; i++ {
		id := fmt.Sprint(i)
		batch = append(batch, preparedRequest(t, r, id, Mutation{RequestID: id, Vector: []float64{float64(i), 2},
			Payload: map[string]string{"large": strings.Repeat("x", 128<<10)}}, false))
	}
	// This batch exceeds both the old 4 MiB KV RPC limit and the onebox's
	// 1 MiB FHA LogChunk. It must now commit as one Blob frame, not be sent
	// to FMeta as business KV mutations or split into partial user commits.
	if _, err = r.appendGroup(ctx, batch, nil); err != nil {
		t.Fatal("Blob batch inherited metadata LogChunk limit", err)
	}
	results, err := group.appendBatch(ctx, batch)
	if err != nil {
		t.Fatal(err)
	}
	for i, result := range results {
		if result.err != nil || result.record.Revision != 1 {
			t.Fatal(result)
		}
		got, err := r.Get(ctx, fmt.Sprint(i))
		if err != nil || got.Revision != 1 || got.Vector[0] != float64(i) || got.Payload["large"] != batch[i].mutation.Payload["large"] {
			t.Fatal("Blob aggregate changed an acknowledged value", got.Revision, err)
		}
	}
	events, err := r.ReadEvents(ctx, 0, 0, 16)
	if err != nil || events.Head != count || len(events.Events) != count {
		t.Fatal(events.Head, len(events.Events), err)
	}
	for _, native := range []*fstore.Error{
		{Category: fstore.Transport, Code: 1, Message: "FSM command exceeds configured LogChunk capacity"},
		{Category: fstore.Remote, Code: 3, Message: "FSM command exceeds configured LogChunk capacity"},
		{Category: fstore.Remote, Code: 1, Message: "invalid unrelated request"},
	} {
		if fstoreBatchTooLarge(native) {
			t.Fatal("unsafe aggregate replay classification", native)
		}
	}
}

func TestFStorePartitionDomains(t *testing.T) {
	master := os.Getenv("FSTORE_TEST_MASTER")
	if master == "" {
		t.Skip("FSTORE_TEST_MASTER is unset; run scripts/fstore-onebox.py")
	}
	r, o, err := OpenFStore(FStoreOptions{
		Master:               master,
		Pool:                 "vecdb",
		Bucket:               "vecdb-tests",
		Timeout:              10 * time.Second,
		PartitionDomains:     true,
		MutationGroupRecords: 128,
		MutationGroupBytes:   4 << 20,
	}, "part-domains/"+uuid.NewString(), 4)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	ctx := context.Background()
	if err := o.Ensure(ctx); err != nil {
		t.Fatal(err)
	}
	svc, err := OpenPartitionedService(ctx, r, o, 4)
	if err != nil {
		t.Fatal(err)
	}

	// Verify cross-partition transaction is rejected as ErrCrossRoute.
	tx := mustTx(t, r)
	mustSet(t, tx, []byte(r.Prefix+"data/0000/test-k"), []byte("a"))
	if err := tx.Set([]byte(r.Prefix+"data/0001/test-k"), []byte("b")); !errors.Is(err, ErrCrossRoute) {
		t.Fatalf("expected ErrCrossRoute across partitions, got %v", err)
	}
	tx.Rollback()

	// Verify MutateBatch across all 4 partition domains + idempotency + Get + List + Sync + Checkpoint.
	const n = 40
	items := make([]BatchMutationItem, n)
	for i := 0; i < n; i++ {
		items[i] = BatchMutationItem{
			ID: fmt.Sprintf("pd-%03d", i),
			Mutation: Mutation{
				RequestID: fmt.Sprintf("pd-req-%03d", i),
				Vector:    []float64{float64(i), 1, 2, 3},
				Payload:   map[string]string{"grp": fmt.Sprintf("g%d", i%4)},
			},
		}
	}
	res := svc.MutateBatch(ctx, items)
	for i, rr := range res {
		if rr.Err != nil || rr.Record.Revision != 1 || rr.Record.ID != items[i].ID {
			t.Fatalf("batch item %d failed: %+v", i, rr)
		}
	}
	// Replay same batch -> idempotent revision 1.
	res2 := svc.MutateBatch(ctx, items)
	for i, rr := range res2 {
		if rr.Err != nil || rr.Record.Revision != 1 {
			t.Fatalf("idempotent replay %d failed: %+v", i, rr)
		}
	}
	// Point Get + ListRecords across all 4 independent partition domains.
	got, err := svc.Get(ctx, "pd-019")
	if err != nil || got.Revision != 1 || got.Vector[0] != 19 {
		t.Fatalf("Get mismatch: %+v err=%v", got, err)
	}
	page, err := svc.ListRecords(ctx, ListOptions{Limit: 100})
	if err != nil || len(page.Records) != n {
		t.Fatalf("ListRecords across partition domains: count=%d err=%v", len(page.Records), err)
	}
	if err := svc.Sync(ctx); err != nil {
		t.Fatal("Sync failed:", err)
	}
	if _, err := svc.Checkpoint(ctx); err != nil {
		t.Fatal("Checkpoint failed:", err)
	}
}
