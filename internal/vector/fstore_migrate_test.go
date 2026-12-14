//go:build fstore

package vector

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	fstore "github.com/youyou-myheart/FStore/bindings/go"
)

func TestFStoreLegacyMigration(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	fixture, objects := openTestFStore(t, "import-fixture/"+uuid.NewString())
	c := mustTx(t, fixture).(*fstoreTransaction).backend.client
	ns := "import/" + uuid.NewString()
	o := FStoreOptions{Master: os.Getenv("FSTORE_TEST_MASTER"), Pool: "vecdb", Bucket: "import-" + uuid.NewString(), Timeout: 5 * time.Second}
	prefix := "vector-v0/" + hex.EncodeToString([]byte(ns)) + "/"
	old := &Repository{Prefix: prefix, Dimension: 2}
	route := "vecdb-txn-v1/" + prefix
	root := c.Group([]byte(route))
	bucket := c.Group([]byte("vecdb-objects-v1/" + o.Bucket))
	col := Collection{TenantID: "tenant", CollectionID: uuid.NewString(), Name: "collection", Dimension: 2}
	col.NamespacePrefix = "tenants/" + col.TenantID + "/" + col.CollectionID + "/"
	tenant := c.Group([]byte(route + col.NamespacePrefix))
	write := func(g *fstore.Group, ms ...fstore.Mutation) {
		t.Helper()
		if _, err := g.Write(ctx, uuid.NewString(), ms); err != nil {
			t.Fatal(err)
		}
	}
	kv := func(k, v string) fstore.Mutation { return fstore.Mutation{Key: []byte(k), Value: []byte(v)} }
	jsonKV := func(k []byte, v any) fstore.Mutation {
		raw, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		return fstore.Mutation{Key: k, Value: raw}
	}
	rec := Record{ID: "preserved", Revision: 1, Vector: []float64{7, 9}}
	stamp := kv(string(fstoreStamp), uuid.NewString())
	write(root, stamp, kv(prefix+"schema", "v2:dimension=2:metric=l2:log=1"+dataLogSchemaSuffix), jsonKV(old.key("record", rec.ID), rec), jsonKV(old.logKey(1), LogEvent{Sequence: 1, Record: rec}), jsonKV([]byte(prefix+"catalog/collections/tenant/collection"), col))
	// More than one native scan page and one checkpoint frame.
	rows := []fstore.Mutation{stamp}
	for j := 0; j < 160; j++ {
		rows = append(rows, kv(prefix+col.NamespacePrefix+fmt.Sprintf("raw/%03d", j), string(bytes.Repeat([]byte{byte(j)}, 2048))))
	}
	write(tenant, rows...)
	objectKey := "migration/" + uuid.NewString()
	if err := objects.Client.Put(ctx, objects.Bucket, objectKey, []byte("legacy checkpoint")); err != nil {
		t.Fatal(err)
	}
	raw, found, err := objects.Client.(*fstoreBlobs).group.Get(ctx, objectIndex(objectKey))
	if err != nil || !found {
		t.Fatal(err)
	}
	write(bucket, fstore.Mutation{Key: objectIndex(objectKey), Value: raw})
	checkUnchanged := func() {
		for _, g := range []*fstore.Group{root, bucket, tenant} {
			if _, found, err := g.Get(ctx, fstoreRootKey); err != nil || found {
				t.Fatal("published before validation", err)
			}
		}
	}
	plan, err := MigrateFStore(ctx, o, ns, false)
	if err != nil || plan.Domains != 3 || plan.Rows != 165 || plan.Published != 0 {
		t.Fatal(plan, err)
	}
	checkUnchanged()
	write(bucket, kv("unexpected", "unknown"))
	if _, err = MigrateFStore(ctx, o, ns, true); err == nil {
		t.Fatal("imported unknown bucket layout")
	}
	checkUnchanged()
	write(bucket, fstore.Mutation{Key: []byte("unexpected"), Delete: true})
	result, err := MigrateFStore(ctx, o, ns, true)
	if err != nil || result.Published != 3 || result.Bytes != plan.Bytes {
		t.Fatal(result, err)
	}
	if result, err = MigrateFStore(ctx, o, ns, true); err != nil || result.Published != 0 || result.Existing != 1 {
		t.Fatal("non-idempotent import", result, err)
	}
	if v, found, err := root.Get(ctx, fstoreStamp); err != nil || !found || !bytes.Equal(v, stamp.Value) {
		t.Fatal("modified source", err)
	}
	r, restored, err := OpenFStore(o, ns, 2)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if got, err := r.Get(ctx, rec.ID); err != nil || got.Revision != 1 || got.Vector[0] != 7 {
		t.Fatal(got, err)
	}
	if got, err := mustTx(t, r).Get(ctx, rows[160].Key); err != nil || !bytes.Equal(got, rows[160].Value) {
		t.Fatal("last tenant row", err)
	}
	body, err := restored.Client.Get(ctx, restored.Bucket, objectKey)
	if err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(body)
	body.Close()
	if err != nil || string(data) != "legacy checkpoint" {
		t.Fatal(string(data), err)
	}
	if _, err = r.Mutate(ctx, "new", Mutation{RequestID: "new", Vector: []float64{1, 2}}, false); err != nil {
		t.Fatal(err)
	}
	if batch, err := r.ReadEvents(ctx, 0, 0, 10); err != nil || batch.Head != 2 || len(batch.Events) != 2 || batch.Events[0].Record.ID != rec.ID {
		t.Fatal(batch, err)
	}
}
