package rpcserver

import (
	"errors"
	"example.com/vector-storage/internal/vector"
	"fmt"
	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	tikverr "github.com/tikv/client-go/v2/error"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"testing"
)

func TestStorageConflictIsAbortedAndUnknownCommitUnavailable(t *testing.T) {
	conflict := tikverr.NewErrWriteConflictWithArgs(0, 0, 0, nil, kvrpcpb.WriteConflict_Optimistic)
	for _, err := range []error{conflict, fmt.Errorf("adapter: %w", conflict), vector.ErrConflict} {
		if got := status.Code(rpcError(err)); got != codes.Aborted {
			t.Fatalf("%v classified as %v", err, got)
		}
	}
	if got := status.Code(rpcError(fmt.Errorf("commit not confirmed; retry same request_id: %w", errors.New("transport disconnected")))); got != codes.Unavailable {
		t.Fatal(got)
	}
}
