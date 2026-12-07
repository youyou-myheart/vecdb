package vectorstore

import (
	"context"
	"errors"

	pb "example.com/vector-storage/api/vectorstore/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

const (
	HeaderTenantID   = "x-tenant-id"
	HeaderCollection = "x-collection"
)

// WithTenantContext attaches multi-tenant collection routing headers to an
// outgoing gRPC context.
func WithTenantContext(ctx context.Context, tenantID, collection string) context.Context {
	return metadata.AppendToOutgoingContext(ctx,
		HeaderTenantID, tenantID,
		HeaderCollection, collection,
	)
}

// CollectionClient scopes all gRPC operations to a specific (tenantID, collection)
// while reusing the parent Client's pooled HTTP/2 connection.
type CollectionClient struct {
	client     *Client
	tenantID   string
	collection string
}

// Collection returns a lightweight handle scoped to a tenant collection,
// sharing the underlying gRPC connection pool.
func (c *Client) Collection(tenantID, collection string) *CollectionClient {
	return &CollectionClient{
		client:     c,
		tenantID:   tenantID,
		collection: collection,
	}
}

func (cc *CollectionClient) ctx(ctx context.Context) context.Context {
	return WithTenantContext(ctx, cc.tenantID, cc.collection)
}

func (cc *CollectionClient) Put(ctx context.Context, req *pb.PutRequest, opts ...grpc.CallOption) (*pb.MutationResponse, error) {
	return cc.client.VectorStoreClient.Put(cc.ctx(ctx), req, opts...)
}

func (cc *CollectionClient) Insert(ctx context.Context, id string, v []float64, payload map[string]string, requestID string) (*pb.MutationResponse, error) {
	zero := uint64(0)
	return cc.Put(ctx, &pb.PutRequest{Id: id, Vector: v, Payload: payload, RequestId: requestID, ExpectedRevision: &zero})
}

func (cc *CollectionClient) Update(ctx context.Context, id string, v []float64, payload map[string]string, revision uint64, requestID string) (*pb.MutationResponse, error) {
	if revision == 0 {
		return nil, errors.New("update revision must be positive")
	}
	return cc.Put(ctx, &pb.PutRequest{Id: id, Vector: v, Payload: payload, RequestId: requestID, ExpectedRevision: &revision})
}

func (cc *CollectionClient) Get(ctx context.Context, id string, opts ...grpc.CallOption) (*pb.Record, error) {
	return cc.client.VectorStoreClient.Get(cc.ctx(ctx), &pb.GetRequest{Id: id}, opts...)
}

func (cc *CollectionClient) Delete(ctx context.Context, req *pb.DeleteRequest, opts ...grpc.CallOption) (*pb.MutationResponse, error) {
	return cc.client.VectorStoreClient.Delete(cc.ctx(ctx), req, opts...)
}

func (cc *CollectionClient) Search(ctx context.Context, req *pb.SearchRequest, opts ...grpc.CallOption) (*pb.SearchResponse, error) {
	return cc.client.VectorStoreClient.Search(cc.ctx(ctx), req, opts...)
}

func (cc *CollectionClient) List(ctx context.Context, req *pb.ListRequest, opts ...grpc.CallOption) (*pb.ListResponse, error) {
	return cc.client.VectorStoreClient.List(cc.ctx(ctx), req, opts...)
}

func (cc *CollectionClient) Checkpoint(ctx context.Context, opts ...grpc.CallOption) (*pb.Manifest, error) {
	return cc.client.VectorStoreClient.Checkpoint(cc.ctx(ctx), &pb.Empty{}, opts...)
}
