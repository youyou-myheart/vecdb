package rpcserver_test

import (
	"context"
	"net"
	"testing"

	pb "example.com/vector-storage/api/vectorstore/v1"
	"example.com/vector-storage/internal/rpcserver"
	"example.com/vector-storage/internal/vector"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type batchBackend struct {
	backend
	batchCalled bool
}

func (b *batchBackend) MutateBatch(_ context.Context, items []vector.BatchMutationItem) []vector.BatchMutationResult {
	b.batchCalled = true
	out := make([]vector.BatchMutationResult, len(items))
	for i, it := range items {
		if it.Mutation.ExpectedRevision != nil && *it.Mutation.ExpectedRevision > 0 {
			out[i] = vector.BatchMutationResult{Err: vector.ErrConflict}
			continue
		}
		out[i] = vector.BatchMutationResult{Record: vector.Record{ID: it.ID, Revision: uint64(i + 1)}}
	}
	return out
}

func TestRPCPutBatchSingleAndMultiTenant(t *testing.T) {
	ctx := context.Background()

	// 1) Single-tenant PutBatch with MutateBatch fast path + mixed valid/invalid/conflict items
	bb := &batchBackend{}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	mgr, err := vector.NewCollectionManager(nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	tenantToken := "tenant-writer-secret-12345"
	if _, err := mgr.CreateTenant(ctx, vector.Tenant{
		ID: "acme",
		APIKeys: []vector.APIKeyRecord{
			{KeyID: "kw", TokenHash: vector.HashAPIToken(tenantToken), Role: vector.RoleAdmin},
		},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.CreateCollection(ctx, "acme", vector.CreateCollectionRequest{
		Name:      "docs",
		Dimension: 2,
	}); err != nil {
		t.Fatal(err)
	}

	srv := rpcserver.NewWithCollections(bb, mgr, "root-batch-token-12345", "unit", true)
	go srv.Serve(lis)
	defer srv.Stop()

	conn, err := grpc.DialContext(ctx, lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	cli := pb.NewVectorStoreClient(conn)

	rootCtx := metadata.NewOutgoingContext(ctx, metadata.Pairs("authorization", "Bearer root-batch-token-12345"))

	// Empty batch rejected
	if _, err := cli.PutBatch(rootCtx, &pb.PutBatchRequest{}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument on empty batch, got %v", err)
	}

	// Oversized batch (>2048) rejected
	huge := make([]*pb.PutRequest, 2049)
	if _, err := cli.PutBatch(rootCtx, &pb.PutBatchRequest{Items: huge}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument on oversized batch, got %v", err)
	}

	// Mixed valid, bad-dim, bad-id, and revision-conflict items
	badRev := uint64(5)
	res, err := cli.PutBatch(rootCtx, &pb.PutBatchRequest{
		Items: []*pb.PutRequest{
			{Id: "ok-1", Vector: []float64{1, 0}, RequestId: "req-1"},
			{Id: "bad-dim", Vector: []float64{1, 0, 0}, RequestId: "req-2"},
			{Id: "", Vector: []float64{1, 0}, RequestId: "req-3"},
			{Id: "conflict-1", Vector: []float64{0, 1}, RequestId: "req-4", ExpectedRevision: &badRev},
		},
	})
	if err != nil {
		t.Fatalf("PutBatch failed: %v", err)
	}
	if !bb.batchCalled {
		t.Fatal("expected MutateBatch fast path to be invoked")
	}
	if len(res.Results) != 4 {
		t.Fatalf("expected 4 results, got %d", len(res.Results))
	}
	if !res.Results[0].Durable || res.Results[0].Token.GetId() != "ok-1" {
		t.Fatalf("expected item 0 durable, got %+v", res.Results[0])
	}
	if res.Results[1].Code != uint32(codes.InvalidArgument) || res.Results[2].Code != uint32(codes.InvalidArgument) {
		t.Fatalf("expected items 1 & 2 InvalidArgument, got %+v, %+v", res.Results[1], res.Results[2])
	}
	if res.Results[3].Code != uint32(codes.FailedPrecondition) && res.Results[3].Code != uint32(codes.Aborted) && res.Results[3].Code != uint32(codes.AlreadyExists) && res.Results[3].Error == "" {
		t.Fatalf("expected item 3 conflict error, got %+v", res.Results[3])
	}

	// 2) Multi-tenant PutBatch routed to CollectionManager
	mtCtx := metadata.NewOutgoingContext(ctx, metadata.Pairs(
		"authorization", "Bearer "+tenantToken,
		"x-tenant-id", "acme",
		"x-collection", "docs",
	))
	mtRes, err := cli.PutBatch(mtCtx, &pb.PutBatchRequest{
		Items: []*pb.PutRequest{
			{Id: "mt-1", Vector: []float64{1, 0}, Payload: map[string]string{"tag": "a"}, RequestId: "mt-r1"},
			{Id: "mt-2", Vector: []float64{0, 1}, Payload: map[string]string{"tag": "b"}, RequestId: "mt-r2"},
			{Id: "mt-bad", Vector: []float64{1}, RequestId: "mt-r3"},
		},
	})
	if err != nil {
		t.Fatalf("multi-tenant PutBatch failed: %v", err)
	}
	if len(mtRes.Results) != 3 || !mtRes.Results[0].Durable || !mtRes.Results[1].Durable || mtRes.Results[2].Code != uint32(codes.InvalidArgument) {
		t.Fatalf("unexpected multi-tenant PutBatch results: %+v", mtRes.Results)
	}
}
