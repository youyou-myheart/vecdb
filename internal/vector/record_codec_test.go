package vector

import (
	"encoding/json"
	"math"
	"reflect"
	"testing"
)

func TestBinaryRecordCodecLosslessAndJSONCompat(t *testing.T) {
	// 1. Exact float32-representable vector takes compact 4B/elem path.
	f32Rec := Record{
		ID:       "vec-f32",
		Revision: 7,
		Vector:   []float64{1.5, -2.25, 0, float64(float32(0.12345))},
		Payload:  map[string]string{"cluster": "c1", "rare": "0"},
	}
	raw32 := encodeRecordBinary(f32Rec)
	if raw32[4]&2 == 0 {
		t.Fatalf("expected float32 compact flag to be set")
	}
	var dec32 Record
	if err := decodeRecord(raw32, &dec32); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(f32Rec, dec32) {
		t.Fatalf("f32 round-trip mismatch:\nwant=%+v\ngot =%+v", f32Rec, dec32)
	}

	// 2. High-precision float64 vector preserves exact 64-bit IEEE-754 bits.
	f64Rec := Record{
		ID:       "vec-f64",
		Revision: 9,
		Vector:   []float64{math.Pi, math.E, 1e-300, -1.2345678901234567},
		Payload:  map[string]string{"k": "v"},
	}
	raw64 := encodeRecordBinary(f64Rec)
	if raw64[4]&2 != 0 {
		t.Fatalf("expected float64 full-precision flag")
	}
	var dec64 Record
	if err := decodeRecord(raw64, &dec64); err != nil {
		t.Fatal(err)
	}
	for i := range f64Rec.Vector {
		if math.Float64bits(f64Rec.Vector[i]) != math.Float64bits(dec64.Vector[i]) {
			t.Fatalf("float64 bit mismatch at %d", i)
		}
	}

	// 3. Envelopes (LogEvent + receipt) round-trip cleanly.
	ackRaw, evRaw := encodeMutationEnvelopesBinary(raw32, "deadbeef", 42, "index-0003")
	var gotAck receipt
	if err := decodeReceipt(ackRaw, &gotAck); err != nil {
		t.Fatal(err)
	}
	if gotAck.Digest != "deadbeef" || !reflect.DeepEqual(gotAck.Record, f32Rec) {
		t.Fatalf("receipt mismatch: %+v", gotAck)
	}
	var gotEv LogEvent
	if err := decodeLogEvent(evRaw, &gotEv); err != nil {
		t.Fatal(err)
	}
	if gotEv.Sequence != 42 || gotEv.PreviousIndex != "index-0003" || !reflect.DeepEqual(gotEv.Record, f32Rec) {
		t.Fatalf("event mismatch: %+v", gotEv)
	}

	// 4. Legacy JSON still decodes transparently.
	jsonRec, _ := json.Marshal(f64Rec)
	var fromJSON Record
	if err := decodeRecord(jsonRec, &fromJSON); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(f64Rec, fromJSON) {
		t.Fatalf("JSON fallback mismatch: %+v", fromJSON)
	}

	// 5. fastMutationDigest is deterministic and sensitive to field changes.
	rev := uint64(3)
	d1, _, err := fastMutationDigest("id1", Mutation{RequestID: "r1", Vector: []float64{1, 2}, Payload: map[string]string{"a": "1", "b": "2"}, ExpectedRevision: &rev}, false)
	if err != nil {
		t.Fatal(err)
	}
	d2, _, err := fastMutationDigest("id1", Mutation{RequestID: "r1", Vector: []float64{1, 2}, Payload: map[string]string{"b": "2", "a": "1"}, ExpectedRevision: &rev}, false)
	if err != nil {
		t.Fatal(err)
	}
	d3, _, err := fastMutationDigest("id1", Mutation{RequestID: "r1", Vector: []float64{1, 3}, Payload: map[string]string{"a": "1", "b": "2"}, ExpectedRevision: &rev}, false)
	if err != nil {
		t.Fatal(err)
	}
	if d1 != d2 || d1 == d3 {
		t.Fatalf("digest determinism check failed: d1=%s d2=%s d3=%s", d1, d2, d3)
	}
}
