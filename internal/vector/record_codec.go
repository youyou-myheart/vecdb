package vector

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math"
	"sort"
)

const (
	recordBinaryMagic  = "VBR1"
	eventBinaryMagic   = "VBE1"
	receiptBinaryMagic = "VBK1"
)

var errCorruptBinaryRecord = errors.New("corrupt binary vector record")

func vectorFitsFloat32(v []float64) bool {
	for _, x := range v {
		if math.Float64bits(float64(float32(x))) != math.Float64bits(x) {
			return false
		}
	}
	return true
}

func encodeRecordBinary(rec Record) []byte {
	f32 := len(rec.Vector) > 0 && vectorFitsFloat32(rec.Vector)
	var flags byte
	if rec.Deleted {
		flags |= 1
	}
	if f32 {
		flags |= 2
	}
	vecBytes := len(rec.Vector) * 8
	if f32 {
		vecBytes = len(rec.Vector) * 4
	}
	size := 4 + 1 + 8 + 4 + len(rec.ID) + 4 + vecBytes + 4
	for k, v := range rec.Payload {
		size += 4 + len(k) + 4 + len(v)
	}
	out := make([]byte, size)
	copy(out[:4], recordBinaryMagic)
	off := 4
	out[off] = flags
	off++
	binary.LittleEndian.PutUint64(out[off:], rec.Revision)
	off += 8
	binary.LittleEndian.PutUint32(out[off:], uint32(len(rec.ID)))
	off += 4
	off += copy(out[off:], rec.ID)
	binary.LittleEndian.PutUint32(out[off:], uint32(len(rec.Vector)))
	off += 4
	if f32 {
		for _, x := range rec.Vector {
			binary.LittleEndian.PutUint32(out[off:], math.Float32bits(float32(x)))
			off += 4
		}
	} else {
		for _, x := range rec.Vector {
			binary.LittleEndian.PutUint64(out[off:], math.Float64bits(x))
			off += 8
		}
	}
	binary.LittleEndian.PutUint32(out[off:], uint32(len(rec.Payload)))
	off += 4
	if len(rec.Payload) > 0 {
		// Deterministic key order for reproducible snapshots and hashes.
		keys := make([]string, 0, len(rec.Payload))
		for k := range rec.Payload {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			v := rec.Payload[k]
			binary.LittleEndian.PutUint32(out[off:], uint32(len(k)))
			off += 4
			off += copy(out[off:], k)
			binary.LittleEndian.PutUint32(out[off:], uint32(len(v)))
			off += 4
			off += copy(out[off:], v)
		}
	}
	return out
}

func decodeRecord(b []byte, out *Record) error {
	if len(b) < 4 || string(b[:4]) != recordBinaryMagic {
		return json.Unmarshal(b, out)
	}
	if len(b) < 4+1+8+4+4+4 {
		return errCorruptBinaryRecord
	}
	off := 4
	flags := b[off]
	off++
	deleted := flags&1 != 0
	f32 := flags&2 != 0
	rev := binary.LittleEndian.Uint64(b[off:])
	off += 8

	if off+4 > len(b) {
		return errCorruptBinaryRecord
	}
	idLen := int(binary.LittleEndian.Uint32(b[off:]))
	off += 4
	if idLen < 0 || off+idLen > len(b) {
		return errCorruptBinaryRecord
	}
	id := string(b[off : off+idLen])
	off += idLen

	if off+4 > len(b) {
		return errCorruptBinaryRecord
	}
	vecLen := int(binary.LittleEndian.Uint32(b[off:]))
	off += 4
	elemSize := 8
	if f32 {
		elemSize = 4
	}
	if vecLen < 0 || vecLen > (len(b)-off)/elemSize {
		return errCorruptBinaryRecord
	}
	var vec []float64
	if vecLen > 0 {
		vec = make([]float64, vecLen)
		if f32 {
			for i := 0; i < vecLen; i++ {
				vec[i] = float64(math.Float32frombits(binary.LittleEndian.Uint32(b[off:])))
				off += 4
			}
		} else {
			for i := 0; i < vecLen; i++ {
				vec[i] = math.Float64frombits(binary.LittleEndian.Uint64(b[off:]))
				off += 8
			}
		}
	}

	if off+4 > len(b) {
		return errCorruptBinaryRecord
	}
	payLen := int(binary.LittleEndian.Uint32(b[off:]))
	off += 4
	var payload map[string]string
	if payLen > 0 {
		if payLen > (len(b)-off)/8 {
			return errCorruptBinaryRecord
		}
		payload = make(map[string]string, payLen)
		for i := 0; i < payLen; i++ {
			if off+4 > len(b) {
				return errCorruptBinaryRecord
			}
			kLen := int(binary.LittleEndian.Uint32(b[off:]))
			off += 4
			if kLen < 0 || off+kLen > len(b) {
				return errCorruptBinaryRecord
			}
			k := string(b[off : off+kLen])
			off += kLen
			if off+4 > len(b) {
				return errCorruptBinaryRecord
			}
			vLen := int(binary.LittleEndian.Uint32(b[off:]))
			off += 4
			if vLen < 0 || off+vLen > len(b) {
				return errCorruptBinaryRecord
			}
			v := string(b[off : off+vLen])
			off += vLen
			payload[k] = v
		}
	}
	if off != len(b) {
		return errCorruptBinaryRecord
	}
	*out = Record{
		ID:       id,
		Revision: rev,
		Vector:   vec,
		Payload:  payload,
		Deleted:  deleted,
	}
	return nil
}

func encodeMutationEnvelopesBinary(encodedRecord []byte, digest string, sequence uint64, previous IndexPartitionID) (ack []byte, event []byte) {
	// Receipt: "VBK1" + createdMS(8) + digLen(4) + digest + recLen(4) + encodedRecord
	ackSize := 4 + 8 + 4 + len(digest) + 4 + len(encodedRecord)
	ack = make([]byte, ackSize)
	copy(ack[:4], receiptBinaryMagic)
	off := 12 // createdMS left 0 (same as omitempty in mutationEnvelopes)
	binary.LittleEndian.PutUint32(ack[off:], uint32(len(digest)))
	off += 4
	off += copy(ack[off:], digest)
	binary.LittleEndian.PutUint32(ack[off:], uint32(len(encodedRecord)))
	off += 4
	copy(ack[off:], encodedRecord)

	// LogEvent: "VBE1" + sequence(8) + prevLen(4) + previous + recLen(4) + encodedRecord
	evSize := 4 + 8 + 4 + len(previous) + 4 + len(encodedRecord)
	event = make([]byte, evSize)
	copy(event[:4], eventBinaryMagic)
	off = 4
	binary.LittleEndian.PutUint64(event[off:], sequence)
	off += 8
	binary.LittleEndian.PutUint32(event[off:], uint32(len(previous)))
	off += 4
	off += copy(event[off:], previous)
	binary.LittleEndian.PutUint32(event[off:], uint32(len(encodedRecord)))
	off += 4
	copy(event[off:], encodedRecord)
	return ack, event
}

func decodeLogEvent(b []byte, out *LogEvent) error {
	if len(b) < 4 || string(b[:4]) != eventBinaryMagic {
		return json.Unmarshal(b, out)
	}
	if len(b) < 4+8+4+4 {
		return errCorruptBinaryRecord
	}
	off := 4
	seq := binary.LittleEndian.Uint64(b[off:])
	off += 8
	prevLen := int(binary.LittleEndian.Uint32(b[off:]))
	off += 4
	if prevLen < 0 || off+prevLen+4 > len(b) {
		return errCorruptBinaryRecord
	}
	prev := IndexPartitionID(b[off : off+prevLen])
	off += prevLen
	recLen := int(binary.LittleEndian.Uint32(b[off:]))
	off += 4
	if recLen < 0 || off+recLen != len(b) {
		return errCorruptBinaryRecord
	}
	var rec Record
	if err := decodeRecord(b[off:off+recLen], &rec); err != nil {
		return err
	}
	*out = LogEvent{
		Sequence:      seq,
		Record:        rec,
		PreviousIndex: prev,
	}
	return nil
}

func decodeReceipt(b []byte, out *receipt) error {
	if len(b) < 4 || string(b[:4]) != receiptBinaryMagic {
		return json.Unmarshal(b, out)
	}
	if len(b) < 4+8+4+4 {
		return errCorruptBinaryRecord
	}
	off := 4
	createdMS := int64(binary.LittleEndian.Uint64(b[off:]))
	off += 8
	digLen := int(binary.LittleEndian.Uint32(b[off:]))
	off += 4
	if digLen < 0 || off+digLen+4 > len(b) {
		return errCorruptBinaryRecord
	}
	digest := string(b[off : off+digLen])
	off += digLen
	recLen := int(binary.LittleEndian.Uint32(b[off:]))
	off += 4
	if recLen < 0 || off+recLen != len(b) {
		return errCorruptBinaryRecord
	}
	var rec Record
	if err := decodeRecord(b[off:off+recLen], &rec); err != nil {
		return err
	}
	*out = receipt{
		Digest:    digest,
		Record:    rec,
		CreatedMS: createdMS,
	}
	return nil
}

// fastMutationDigest computes a deterministic SHA-256 hex digest and estimated
// encoded byte size without allocating a JSON representation of the vector.
func fastMutationDigest(id string, m Mutation, deleted bool) (string, int, error) {
	for _, x := range m.Vector {
		if math.IsNaN(x) || math.IsInf(x, 0) {
			return "", 0, errors.New("vector contains NaN or Inf")
		}
	}
	h := sha256.New()
	var buf [8]byte
	writeU32 := func(v uint32) {
		binary.LittleEndian.PutUint32(buf[:4], v)
		h.Write(buf[:4])
	}
	writeU64 := func(v uint64) {
		binary.LittleEndian.PutUint64(buf[:8], v)
		h.Write(buf[:8])
	}
	h.Write([]byte("VBM1"))
	writeU32(uint32(len(id)))
	h.Write([]byte(id))
	if deleted {
		h.Write([]byte{1})
	} else {
		h.Write([]byte{0})
	}
	writeU32(uint32(len(m.RequestID)))
	h.Write([]byte(m.RequestID))
	if m.ExpectedRevision != nil {
		h.Write([]byte{1})
		writeU64(*m.ExpectedRevision)
	} else {
		h.Write([]byte{0})
	}
	writeU32(uint32(len(m.Vector)))
	for _, x := range m.Vector {
		writeU64(math.Float64bits(x))
	}
	writeU32(uint32(len(m.Payload)))
	size := 64 + len(id) + len(m.RequestID) + len(m.Vector)*8
	if len(m.Payload) > 0 {
		keys := make([]string, 0, len(m.Payload))
		for k := range m.Payload {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			v := m.Payload[k]
			writeU32(uint32(len(k)))
			h.Write([]byte(k))
			writeU32(uint32(len(v)))
			h.Write([]byte(v))
			size += len(k) + len(v) + 12
		}
	}
	var sum [sha256.Size]byte
	h.Sum(sum[:0])
	return hex.EncodeToString(sum[:]), size, nil
}
