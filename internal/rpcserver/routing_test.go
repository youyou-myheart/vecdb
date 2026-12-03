package rpcserver

import (
	pb "example.com/vector-storage/api/vectorstore/v1"
	"example.com/vector-storage/internal/vector"
	"testing"
)

func TestClusterRoutingProtoConversion(t *testing.T) {
	r := &vector.ClusterRouting{Version: 1, Centers: [][]float64{{-10, 0}, {10, 0}}}
	out := rpcRouting(r)
	if len(out.Centers) != 2 || out.Centers[0].Vector[0] != -10 {
		t.Fatal(out)
	}
	out.Centers[0].Vector[0] = 0
	if r.Centers[0][0] != -10 {
		t.Fatal("RPC aliases immutable routing")
	}
	state := vector.ClusterStatus{GraphHeads: map[vector.IndexPartitionID]vector.GraphHead{"index-0000": {Sources: map[string]uint64{"0": 9007199254740993}}}, DataProgress: map[string]vector.DataProgress{"data-0000": {Head: 9007199254740994, Completed: 9007199254740993, OwnerAvailable: true, Known: true, Fresh: true, ObservedAtMS: 1000, ObservedEpoch: 7}}}
	wire := &pb.ClusterStatus{}
	if e := convert(state, wire); e != nil {
		t.Fatal(e)
	}
	if wire.GraphHeads["index-0000"].Sources["0"] != 9007199254740993 || wire.DataProgress["data-0000"].CompletedLsn != 9007199254740993 || !wire.DataProgress["data-0000"].OwnerAvailable {
		t.Fatal(wire)
	}
	if d := wire.DataProgress["data-0000"]; !d.ProgressKnown || !d.ProgressFresh || d.ObservedAtMs != 1000 || d.ObservedEpoch != 7 {
		t.Fatal("progress freshness lost in RPC conversion", d)
	}
	layout := &pb.Layout{}
	if e := convert(vector.PartitionLayout{Bindings: []vector.PartitionBinding{{Data: -1, Index: "index-0000"}}}, layout); e != nil || layout.Bindings[0].DataPartition != -1 {
		t.Fatal(layout, e)
	}
}

func TestClusterStatusProtoConversionIgnoresInternalFields(t *testing.T) {
	pos := &vector.GraphPosition{Sequence: 7, DataOffset: 12, Hash: "abc"}
	owner := vector.Ownership{
		Partition:     "index-0000~sess",
		Node:          "w1",
		Session:       "s1",
		URL:           "http://127.0.0.1:18090",
		Epoch:         3,
		Expires:       999999,
		Ready:         true,
		GraphPosition: pos,
		Released:      true,
	}
	state := vector.ClusterStatus{
		ReplicaOwners: map[vector.IndexPartitionID]vector.ReplicaOwners{
			"index-0000": {Owners: []vector.Ownership{owner}},
		},
		GraphHeads: map[vector.IndexPartitionID]vector.GraphHead{
			"index-0000": {
				Term:      2,
				Leader:    owner,
				Committed: *pos,
				Visible:   *pos,
			},
		},
	}
	// Verify JSON containing raw_active/raw_sealed/graph_position/released
	// unmarshals cleanly into pb.ClusterStatus without failing GetSearchRoutes/GetCluster.
	wire := &pb.ClusterStatus{}
	if e := convert(state, wire); e != nil {
		t.Fatalf("convert failed on Ownership.GraphPosition/Released: %v", e)
	}
	if got := wire.ReplicaOwners["index-0000"].Owners; len(got) != 1 || got[0].Epoch != 3 {
		t.Fatalf("unexpected converted replica owners: %+v", got)
	}
	withRaw := map[string]any{
		"graph_heads": map[string]any{
			"index-0000": map[string]any{
				"term":       2,
				"raw_active": map[string]any{"id": "run-1", "after": 0},
				"raw_sealed": []map[string]any{{"id": "run-0", "after": 0, "through": 5}},
			},
		},
	}
	wire = &pb.ClusterStatus{}
	if e := convert(withRaw, wire); e != nil {
		t.Fatalf("convert failed on GraphHead.RawActive/RawSealed: %v", e)
	}
	if wire.GraphHeads["index-0000"].Term != 2 {
		t.Fatalf("unexpected converted graph head: %+v", wire.GraphHeads["index-0000"])
	}
}
