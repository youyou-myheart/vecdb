package rpcserver_test

import (
	"context"
	"net"
	"testing"

	pb "example.com/vector-storage/api/vectorstore/v1"
	"example.com/vector-storage/internal/rpcserver"
	"example.com/vector-storage/internal/vector"
	sdk "example.com/vector-storage/sdk/go"
	"google.golang.org/grpc/codes"
)

type batchStubBackend struct {
	backend
	batchCalls int
}

func (b *batchStubBackend) MutateBatch(ctx context.Context, items []vector.BatchMutationItem) []vector.BatchMutationResult {
	b.batchCalls++
	out := make([]vector.BatchMutationResult, len(items))
	for i, it := range items {
		out[i].Record, out[i].Err = b.Mutate(ctx, it.ID, it.Mutation, it.Deleted)
	}
	return out
}

func TestPutBatchRPC(t *testing.T) {
	b := &batchStubBackend{}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := rpcserver.New(b, "rpc-unit-token-12345", "unit", true)
	go s.Serve(l)
	t.Cleanup(s.Stop)

	ctx := context.Background()
	c, err := sdk.Dial(ctx, l.Addr().String(), "rpc-unit-token-12345", sdk.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	badRev := uint64(5)
	resp, err := c.PutBatch(ctx, &pb.PutBatchRequest{
		Items: []*pb.PutRequest{
			{Id: "v1", RequestId: "r1", Vector: []float64{1, 2}, Payload: map[string]string{"k": "a"}},
			{Id: "", RequestId: "r2", Vector: []float64{1, 2}},                              // invalid id
			{Id: "v3", RequestId: "r3", Vector: []float64{1, 2, 3}},                         // wrong dim
			{Id: "v4", RequestId: "r4", Vector: []float64{4, 5}, ExpectedRevision: &badRev}, // conflict
			{Id: "v5", RequestId: "r5", Vector: []float64{6, 7}},                            // valid
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if b.batchCalls != 1 {
		t.Fatalf("expected MutateBatch fast path to be called once, got %d", b.batchCalls)
	}
	if len(resp.Results) != 5 {
		t.Fatalf("expected 5 results, got %d", len(resp.Results))
	}
	if !resp.Results[0].Durable || resp.Results[0].Token.Id != "v1" || resp.Results[0].Token.Revision != 1 {
		t.Fatalf("item 0 unexpected: %+v", resp.Results[0])
	}
	if resp.Results[1].Durable || resp.Results[1].Code != uint32(codes.InvalidArgument) {
		t.Fatalf("item 1 expected InvalidArgument, got %+v", resp.Results[1])
	}
	if resp.Results[2].Durable || resp.Results[2].Code != uint32(codes.InvalidArgument) {
		t.Fatalf("item 2 expected InvalidArgument, got %+v", resp.Results[2])
	}
	if resp.Results[3].Durable || resp.Results[3].Code != uint32(codes.Aborted) {
		t.Fatalf("item 3 expected Aborted conflict, got %+v", resp.Results[3])
	}
	if !resp.Results[4].Durable || resp.Results[4].Token.Id != "v5" || resp.Results[4].Token.Revision != 1 {
		t.Fatalf("item 4 unexpected: %+v", resp.Results[4])
	}
}
