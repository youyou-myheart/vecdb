package rpcserver_test

import (
	"context"
	"net"
	"testing"
	"time"

	pb "example.com/vector-storage/api/vectorstore/v1"
	"example.com/vector-storage/internal/rpcserver"
	"example.com/vector-storage/internal/vector"
	sdk "example.com/vector-storage/sdk/go"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type stubLegacyBackend struct {
	dim int
	idx *vector.HNSWIndex
}

func (b *stubLegacyBackend) VectorDimension() int { return b.dim }
func (b *stubLegacyBackend) Get(_ context.Context, id string) (vector.Record, error) {
	return vector.Record{}, vector.ErrNotFound
}
func (b *stubLegacyBackend) Mutate(_ context.Context, id string, m vector.Mutation, del bool) (vector.Record, error) {
	r := vector.Record{ID: id, Revision: 1, Vector: m.Vector, Payload: m.Payload, Deleted: del}
	return r, b.idx.Apply([]vector.Record{r})
}
func (b *stubLegacyBackend) ListRecords(context.Context, vector.ListOptions) (vector.RecordPage, error) {
	return vector.RecordPage{}, nil
}
func (b *stubLegacyBackend) Sync(context.Context) error { return nil }
func (b *stubLegacyBackend) SearchContext(_ context.Context, q vector.Search) ([]vector.Hit, error) {
	return b.idx.Search(q)
}
func (b *stubLegacyBackend) Layout() vector.PartitionLayout                 { return vector.PartitionLayout{DataPartitions: 1} }
func (b *stubLegacyBackend) Checkpoint(context.Context) (vector.Manifest, error) { return vector.Manifest{}, nil }
func (b *stubLegacyBackend) Rebuild(context.Context) error                  { return nil }
func (b *stubLegacyBackend) PruneState(context.Context) (any, error)        { return map[string]any{}, nil }

func TestGRPCAndGoSDKMultiTenantRBACAndIsolation(t *testing.T) {
	ctx := context.Background()
	legacyIdx, err := vector.NewHNSWIndex(4, vector.DefaultIndexConfig())
	if err != nil {
		t.Fatal(err)
	}
	legacy := &stubLegacyBackend{dim: 4, idx: legacyIdx}

	mgr, err := vector.NewCollectionManager(nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	adminTokA := "tenant-a-admin-token-1234"
	writerTokA := "tenant-a-writer-token-1234"
	readerTokA := "tenant-a-reader-token-1234"
	adminTokB := "tenant-b-admin-token-1234"
	rootTok := "super-secret-root-token-9999"

	if _, err := mgr.CreateTenant(ctx, vector.Tenant{
		ID: "tenant-a",
		APIKeys: []vector.APIKeyRecord{
			{KeyID: "adm", TokenHash: vector.HashAPIToken(adminTokA), Role: vector.RoleAdmin},
			{KeyID: "wrt", TokenHash: vector.HashAPIToken(writerTokA), Role: vector.RoleWriter},
			{KeyID: "rdr", TokenHash: vector.HashAPIToken(readerTokA), Role: vector.RoleReader},
		},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.CreateTenant(ctx, vector.Tenant{
		ID: "tenant-b",
		APIKeys: []vector.APIKeyRecord{
			{KeyID: "adm", TokenHash: vector.HashAPIToken(adminTokB), Role: vector.RoleAdmin},
		},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.CreateCollection(ctx, "tenant-a", vector.CreateCollectionRequest{Name: "docs", Dimension: 4}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.CreateCollection(ctx, "tenant-b", vector.CreateCollectionRequest{Name: "docs", Dimension: 4}); err != nil {
		t.Fatal(err)
	}

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := rpcserver.NewWithCollections(legacy, mgr, rootTok, "test/mt", true)
	go func() { _ = srv.Serve(lis) }()
	defer srv.Stop()

	dial := func(tok string) *sdk.Client {
		c, err := sdk.Dial(ctx, lis.Addr().String(), tok, sdk.Options{Timeout: 5 * time.Second})
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		t.Cleanup(func() { _ = c.Close() })
		return c
	}

	cAdminA := dial(adminTokA)
	cWriterA := dial(writerTokA)
	cReaderA := dial(readerTokA)
	cAdminB := dial(adminTokB)
	cRoot := dial(rootTok)

	// 1. Writer inserts & updates into tenant-a/docs via Go SDK CollectionClient.
	colW := cWriterA.Collection("tenant-a", "docs")
	mut1, err := colW.Insert(ctx, "v1", []float64{1, 0, 0, 0}, map[string]string{"tag": "news"}, "req-1")
	if err != nil || mut1.GetToken().GetRevision() != 1 {
		t.Fatalf("writer Insert failed: %+v err=%v", mut1, err)
	}
	mut2, err := colW.Update(ctx, "v1", []float64{0.9, 0.1, 0, 0}, map[string]string{"tag": "tech"}, 1, "req-2")
	if err != nil || mut2.GetToken().GetRevision() != 2 {
		t.Fatalf("writer Update failed: %+v err=%v", mut2, err)
	}
	// Writer MUST be forbidden from Checkpoint (requires RoleAdmin).
	if _, err := colW.Checkpoint(ctx); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected PermissionDenied for writer Checkpoint, got %v", err)
	}

	// 2. Reader can Get, List, and Search tenant-a/docs, but CANNOT Put or Delete.
	colR := cReaderA.Collection("tenant-a", "docs")
	rec, err := colR.Get(ctx, "v1")
	if err != nil || rec.GetRevision() != 2 || rec.GetPayload()["tag"] != "tech" {
		t.Fatalf("reader Get failed: %+v err=%v", rec, err)
	}
	listResp, err := colR.List(ctx, &pb.ListRequest{Limit: 10})
	if err != nil || len(listResp.GetRecords()) != 1 {
		t.Fatalf("reader List failed: %+v err=%v", listResp, err)
	}
	searchResp, err := colR.Search(ctx, &pb.SearchRequest{Vector: []float64{1, 0, 0, 0}, K: 3, Filter: map[string]string{"tag": "tech"}})
	if err != nil || len(searchResp.GetHits()) != 1 || searchResp.GetHits()[0].GetId() != "v1" {
		t.Fatalf("reader Search failed: %+v err=%v", searchResp, err)
	}
	if _, err := colR.Insert(ctx, "v2", []float64{0, 1, 0, 0}, nil, "req-r-put"); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected PermissionDenied for reader Put, got %v", err)
	}
	if _, err := colR.Delete(ctx, &pb.DeleteRequest{Id: "v1", RequestId: "req-r-del"}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected PermissionDenied for reader Delete, got %v", err)
	}

	// 3. Cross-tenant isolation: tenant-b admin CANNOT read tenant-a/docs, and tenant-b/docs is empty.
	if _, err := cAdminB.Collection("tenant-a", "docs").Get(ctx, "v1"); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected PermissionDenied for cross-tenant Get, got %v", err)
	}
	if resp, err := cAdminB.Collection("tenant-b", "docs").List(ctx, &pb.ListRequest{Limit: 10}); err != nil || len(resp.GetRecords()) != 0 {
		t.Fatalf("tenant-b/docs should be isolated and empty: %+v err=%v", resp, err)
	}

	// 4. Admin can Checkpoint and Delete.
	colA := cAdminA.Collection("tenant-a", "docs")
	if _, err := colA.Checkpoint(ctx); err != nil {
		t.Fatalf("admin Checkpoint failed: %v", err)
	}
	if _, err := colA.Delete(ctx, &pb.DeleteRequest{Id: "v1", RequestId: "req-del-1"}); err != nil {
		t.Fatalf("admin Delete failed: %v", err)
	}
	if _, err := colR.Get(ctx, "v1"); status.Code(err) != codes.NotFound {
		t.Fatalf("expected NotFound after delete, got %v", err)
	}

	// 5. Legacy single-collection RPCs (no tenant headers) continue working with rootToken!
	if _, err := cRoot.Put(ctx, &pb.PutRequest{Id: "legacy-1", RequestId: "l-1", Vector: []float64{0, 0, 1, 0}}); err != nil {
		t.Fatalf("legacy Put failed: %v", err)
	}
	if resp, err := cRoot.Search(ctx, &pb.SearchRequest{Vector: []float64{0, 0, 1, 0}, K: 1}); err != nil || len(resp.GetHits()) != 1 || resp.GetHits()[0].GetId() != "legacy-1" {
		t.Fatalf("legacy Search failed: %+v err=%v", resp, err)
	}
}
