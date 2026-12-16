package rpcserver

import (
	"context"
	"crypto/subtle"
	"strings"

	pb "example.com/vector-storage/api/vectorstore/v1"
	"example.com/vector-storage/internal/vector"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const (
	HeaderTenantID   = "x-tenant-id"
	HeaderCollection = "x-collection"
)

type tenantCtxKey struct{}

type tenantTarget struct {
	tenantID   string
	collection string
}

func withTenantTarget(ctx context.Context, t tenantTarget) context.Context {
	return context.WithValue(ctx, tenantCtxKey{}, t)
}

func tenantFromContext(ctx context.Context) (tenantTarget, bool) {
	t, ok := ctx.Value(tenantCtxKey{}).(tenantTarget)
	return t, ok
}

func requiredRoleForMethod(fullMethod string) (vector.Role, bool) {
	switch fullMethod {
	case pb.VectorStore_Get_FullMethodName,
		pb.VectorStore_Search_FullMethodName,
		pb.VectorStore_List_FullMethodName,
		pb.VectorStore_Health_FullMethodName:
		return vector.RoleReader, true
	case pb.VectorStore_Put_FullMethodName,
		pb.VectorStore_PutBatch_FullMethodName,
		pb.VectorStore_Delete_FullMethodName:
		return vector.RoleWriter, true
	case pb.VectorStore_Checkpoint_FullMethodName:
		return vector.RoleAdmin, true
	default:
		return "", false
	}
}

func authenticateTenantRPC(ctx context.Context, fullMethod, rootToken string, mgr *vector.CollectionManager) (context.Context, bool, error) {
	tVals := metadata.ValueFromIncomingContext(ctx, HeaderTenantID)
	cVals := metadata.ValueFromIncomingContext(ctx, HeaderCollection)
	if len(tVals) == 0 && len(cVals) == 0 {
		return ctx, false, nil
	}
	if mgr == nil {
		return ctx, true, status.Error(codes.Unimplemented, "multi-tenant collections unavailable")
	}
	if len(tVals) != 1 || len(cVals) != 1 || strings.TrimSpace(tVals[0]) == "" || strings.TrimSpace(cVals[0]) == "" {
		return ctx, true, status.Error(codes.InvalidArgument, "both x-tenant-id and x-collection headers are required")
	}
	targetTenant := strings.TrimSpace(tVals[0])
	targetCol := strings.TrimSpace(cVals[0])

	needRole, supported := requiredRoleForMethod(fullMethod)
	if !supported {
		return ctx, true, status.Error(codes.Unimplemented, "method not supported for multi-tenant collection RPC")
	}

	authVals := metadata.ValueFromIncomingContext(ctx, "authorization")
	if len(authVals) != 1 {
		return ctx, true, status.Error(codes.Unauthenticated, "missing authorization token")
	}
	bearer := vector.ParseBearerToken(authVals[0])
	if bearer == "" {
		return ctx, true, status.Error(codes.Unauthenticated, "invalid authorization token")
	}
	isRoot := len(rootToken) >= 16 && subtle.ConstantTimeCompare([]byte(bearer), []byte(rootToken)) == 1
	if !isRoot {
		authedTenant, role, ok := mgr.Authenticate(bearer)
		if !ok {
			return ctx, true, status.Error(codes.Unauthenticated, "invalid tenant API key")
		}
		if authedTenant != targetTenant {
			return ctx, true, status.Error(codes.PermissionDenied, "tenant access denied")
		}
		if !vector.RoleAllows(role, needRole) {
			return ctx, true, status.Error(codes.PermissionDenied, "insufficient tenant role")
		}
	}
	return withTenantTarget(ctx, tenantTarget{tenantID: targetTenant, collection: targetCol}), true, nil
}
