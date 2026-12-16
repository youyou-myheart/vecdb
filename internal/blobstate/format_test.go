package blobstate

import (
	"bytes"
	"reflect"
	"testing"
)

func TestFrameVBS2RoundTripAndVBS1Compat(t *testing.T) {
	orig := frame{
		WrittenMS:      1700000000123,
		Kind:           2,
		Previous:       11,
		Snapshot:       22,
		Next:           33,
		PreviousOffset: 44,
		Revision:       55,
		RequestID:      "req-42",
		Digest:         [32]byte{1, 2, 3, 4, 5},
		Matched:        true,
		Failed:         7,
		Mutations: []Mutation{
			{Key: "k1", Value: []byte{0, 1, 2, 255}},
			{Key: "k2", Value: []byte{}, Delete: false},
			{Key: "k3", Delete: true},
		},
		Receipts: map[string]Receipt{
			"r1": {WrittenMS: 123, Revision: 54, Digest: [32]byte{9, 8, 7}, Matched: true, Failed: 0},
		},
		Garbage: []uint64{100, 200, 300},
	}

	rawV2, err := encode(orig)
	if err != nil {
		t.Fatal(err)
	}
	if string(rawV2[:4]) != "VBS2" {
		t.Fatalf("expected VBS2 magic, got %q", rawV2[:4])
	}
	gotV2, err := decodeFrame(bytes.NewReader(rawV2))
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(orig, gotV2) {
		t.Fatalf("VBS2 mismatch:\nwant=%+v\ngot =%+v", orig, gotV2)
	}

	// Verify VBS1 legacy gob frames still decode cleanly.
	rawV1, err := encodeVBS1(orig)
	if err != nil {
		t.Fatal(err)
	}
	if string(rawV1[:4]) != "VBS1" {
		t.Fatalf("expected VBS1 magic, got %q", rawV1[:4])
	}
	gotV1, err := decodeFrame(bytes.NewReader(rawV1))
	if err != nil {
		t.Fatal(err)
	}
	if gotV1.Revision != orig.Revision || len(gotV1.Mutations) != len(orig.Mutations) || gotV1.RequestID != orig.RequestID {
		t.Fatalf("VBS1 decode mismatch: %+v", gotV1)
	}

	// Verify corrupted CRC is rejected.
	corrupt := bytes.Clone(rawV2)
	corrupt[len(corrupt)-1] ^= 0xFF
	if _, err := decodeFrame(bytes.NewReader(corrupt)); err != ErrCorrupt {
		t.Fatalf("expected ErrCorrupt, got %v", err)
	}
}
