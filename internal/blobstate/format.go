// Package blobstate materializes ordered state from an append-only Blob journal.
// KV contains only the current writer/root descriptor. Mutation batches, receipts
// and checkpoints are durable Blob records, never remote KV transactions.
package blobstate

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/gob"
	"errors"
	"hash/crc32"
	"io"
)

const maxFrame = 32 << 20

var crcTable = crc32.MakeTable(crc32.Castagnoli)
var ErrCorrupt = errors.New("corrupt Blob state journal")
var ErrConflict = errors.New("Blob state revision changed")
var ErrClosed = errors.New("Blob state node closed")
var ErrLegacy = errors.New("legacy KV namespace requires offline migration before opening Blob state format")
var ErrUnavailable = errors.New("Blob replica unavailable")

type Mutation struct {
	Key    string
	Value  []byte
	Delete bool
}
type Compare struct {
	Key          string
	HasExists    bool
	Exists       bool
	Value        []byte
	CompareValue bool
}
type Row struct {
	Key   string
	Value []byte
}
type Receipt struct {
	WrittenMS int64
	Revision  uint64
	Digest    [32]byte
	Matched   bool
	Failed    uint32
}

type frame struct {
	WrittenMS                int64
	Kind                     uint8 // 1 header, 2 mutation, 3 next segment, 4 snapshot row batch
	Previous, Snapshot, Next uint64
	PreviousOffset           uint64
	Revision                 uint64
	RequestID                string
	Digest                   [32]byte
	Matched                  bool
	Failed                   uint32
	Mutations                []Mutation
	Receipts                 map[string]Receipt
	Garbage                  []uint64
}

// Length and CRC cover the encoded batch. Only an incomplete final frame in a
// sealed log may be discarded. A complete corrupt frame always fails recovery.
// VBS2 uses a compact zero-reflection binary layout; decodeFrame still reads
// legacy VBS1 (gob) frames for seamless backward compatibility.
func encode(v any) ([]byte, error) {
	f, ok := v.(frame)
	if !ok {
		return encodeVBS1(v)
	}
	return encodeVBS2(f)
}

func encodeVBS1(v any) ([]byte, error) {
	var b bytes.Buffer
	if err := gob.NewEncoder(&b).Encode(v); err != nil {
		return nil, err
	}
	if b.Len() > maxFrame {
		return nil, errors.New("Blob state frame exceeds 32 MiB")
	}
	out := make([]byte, 12+b.Len())
	copy(out, "VBS1")
	binary.LittleEndian.PutUint32(out[4:], uint32(b.Len()))
	binary.LittleEndian.PutUint32(out[8:], crc32.Checksum(b.Bytes(), crcTable))
	copy(out[12:], b.Bytes())
	return out, nil
}

func encodeVBS2(f frame) ([]byte, error) {
	// Fixed header fields: 1+1+4+8*6+32 = 86 bytes
	// Plus: 4+len(RequestID) + 4(muts) + 4(receipts) + 4(garbage)
	size := 86 + 4 + len(f.RequestID) + 4 + 4 + 4
	for _, m := range f.Mutations {
		size += 4 + len(m.Key) + 1 + 4 + len(m.Value)
	}
	for k := range f.Receipts {
		size += 4 + len(k) + 8 + 8 + 32 + 1 + 4
	}
	size += len(f.Garbage) * 8
	if size > maxFrame {
		return nil, errors.New("Blob state frame exceeds 32 MiB")
	}
	out := make([]byte, 12+size)
	copy(out[:4], "VBS2")
	binary.LittleEndian.PutUint32(out[4:8], uint32(size))
	p := out[12:]
	off := 0
	p[off] = f.Kind
	off++
	if f.Matched {
		p[off] = 1
	}
	off++
	binary.LittleEndian.PutUint32(p[off:], f.Failed)
	off += 4
	binary.LittleEndian.PutUint64(p[off:], uint64(f.WrittenMS))
	off += 8
	binary.LittleEndian.PutUint64(p[off:], f.Previous)
	off += 8
	binary.LittleEndian.PutUint64(p[off:], f.Snapshot)
	off += 8
	binary.LittleEndian.PutUint64(p[off:], f.Next)
	off += 8
	binary.LittleEndian.PutUint64(p[off:], f.PreviousOffset)
	off += 8
	binary.LittleEndian.PutUint64(p[off:], f.Revision)
	off += 8
	copy(p[off:off+32], f.Digest[:])
	off += 32

	binary.LittleEndian.PutUint32(p[off:], uint32(len(f.RequestID)))
	off += 4
	off += copy(p[off:], f.RequestID)

	binary.LittleEndian.PutUint32(p[off:], uint32(len(f.Mutations)))
	off += 4
	for _, m := range f.Mutations {
		binary.LittleEndian.PutUint32(p[off:], uint32(len(m.Key)))
		off += 4
		off += copy(p[off:], m.Key)
		if m.Delete {
			p[off] = 1
		}
		off++
		binary.LittleEndian.PutUint32(p[off:], uint32(len(m.Value)))
		off += 4
		off += copy(p[off:], m.Value)
	}

	binary.LittleEndian.PutUint32(p[off:], uint32(len(f.Receipts)))
	off += 4
	for k, r := range f.Receipts {
		binary.LittleEndian.PutUint32(p[off:], uint32(len(k)))
		off += 4
		off += copy(p[off:], k)
		binary.LittleEndian.PutUint64(p[off:], uint64(r.WrittenMS))
		off += 8
		binary.LittleEndian.PutUint64(p[off:], r.Revision)
		off += 8
		copy(p[off:off+32], r.Digest[:])
		off += 32
		if r.Matched {
			p[off] = 1
		}
		off++
		binary.LittleEndian.PutUint32(p[off:], r.Failed)
		off += 4
	}

	binary.LittleEndian.PutUint32(p[off:], uint32(len(f.Garbage)))
	off += 4
	for _, g := range f.Garbage {
		binary.LittleEndian.PutUint64(p[off:], g)
		off += 8
	}

	binary.LittleEndian.PutUint32(out[8:12], crc32.Checksum(p, crcTable))
	return out, nil
}

func decodeVBS2(b []byte) (frame, error) {
	var f frame
	if len(b) < 86+4+4+4+4 {
		return f, ErrCorrupt
	}
	off := 0
	f.Kind = b[off]
	off++
	f.Matched = b[off] != 0
	off++
	f.Failed = binary.LittleEndian.Uint32(b[off:])
	off += 4
	f.WrittenMS = int64(binary.LittleEndian.Uint64(b[off:]))
	off += 8
	f.Previous = binary.LittleEndian.Uint64(b[off:])
	off += 8
	f.Snapshot = binary.LittleEndian.Uint64(b[off:])
	off += 8
	f.Next = binary.LittleEndian.Uint64(b[off:])
	off += 8
	f.PreviousOffset = binary.LittleEndian.Uint64(b[off:])
	off += 8
	f.Revision = binary.LittleEndian.Uint64(b[off:])
	off += 8
	copy(f.Digest[:], b[off:off+32])
	off += 32

	readBytes := func() ([]byte, error) {
		if off+4 > len(b) {
			return nil, ErrCorrupt
		}
		n := int(binary.LittleEndian.Uint32(b[off:]))
		off += 4
		if n < 0 || off+n > len(b) {
			return nil, ErrCorrupt
		}
		res := b[off : off+n]
		off += n
		return res, nil
	}
	reqID, err := readBytes()
	if err != nil {
		return f, err
	}
	f.RequestID = string(reqID)

	if off+4 > len(b) {
		return f, ErrCorrupt
	}
	mutCount := int(binary.LittleEndian.Uint32(b[off:]))
	off += 4
	if mutCount > 0 {
		if mutCount > (len(b)-off)/9 {
			return f, ErrCorrupt
		}
		f.Mutations = make([]Mutation, mutCount)
		for i := 0; i < mutCount; i++ {
			k, err := readBytes()
			if err != nil {
				return f, err
			}
			if off+1 > len(b) {
				return f, ErrCorrupt
			}
			del := b[off] != 0
			off++
			val, err := readBytes()
			if err != nil {
				return f, err
			}
			var valCopy []byte
			if len(val) > 0 {
				valCopy = bytes.Clone(val)
			} else if !del {
				valCopy = []byte{}
			}
			f.Mutations[i] = Mutation{Key: string(k), Value: valCopy, Delete: del}
		}
	}

	if off+4 > len(b) {
		return f, ErrCorrupt
	}
	recCount := int(binary.LittleEndian.Uint32(b[off:]))
	off += 4
	if recCount > 0 {
		if recCount > (len(b)-off)/57 {
			return f, ErrCorrupt
		}
		f.Receipts = make(map[string]Receipt, recCount)
		for i := 0; i < recCount; i++ {
			k, err := readBytes()
			if err != nil {
				return f, err
			}
			if off+53 > len(b) {
				return f, ErrCorrupt
			}
			var r Receipt
			r.WrittenMS = int64(binary.LittleEndian.Uint64(b[off:]))
			off += 8
			r.Revision = binary.LittleEndian.Uint64(b[off:])
			off += 8
			copy(r.Digest[:], b[off:off+32])
			off += 32
			r.Matched = b[off] != 0
			off++
			r.Failed = binary.LittleEndian.Uint32(b[off:])
			off += 4
			f.Receipts[string(k)] = r
		}
	}

	if off+4 > len(b) {
		return f, ErrCorrupt
	}
	gcCount := int(binary.LittleEndian.Uint32(b[off:]))
	off += 4
	if gcCount > 0 {
		if gcCount > (len(b)-off)/8 {
			return f, ErrCorrupt
		}
		f.Garbage = make([]uint64, gcCount)
		for i := 0; i < gcCount; i++ {
			f.Garbage[i] = binary.LittleEndian.Uint64(b[off:])
			off += 8
		}
	}
	if off != len(b) {
		return f, ErrCorrupt
	}
	return f, nil
}

func decodeFrame(r io.Reader) (frame, error) {
	var h [12]byte
	if _, err := io.ReadFull(r, h[:]); err != nil {
		return frame{}, err
	}
	magic := string(h[:4])
	n := binary.LittleEndian.Uint32(h[4:])
	if (magic != "VBS1" && magic != "VBS2") || n == 0 || n > maxFrame {
		return frame{}, ErrCorrupt
	}
	b := make([]byte, n)
	if _, err := io.ReadFull(r, b); err != nil {
		return frame{}, err
	}
	if crc32.Checksum(b, crcTable) != binary.LittleEndian.Uint32(h[8:]) {
		return frame{}, ErrCorrupt
	}
	if magic == "VBS2" {
		return decodeVBS2(b)
	}
	var f frame
	if err := gob.NewDecoder(bytes.NewReader(b)).Decode(&f); err != nil {
		return f, ErrCorrupt
	}
	return f, nil
}

// Versioned, length-delimited command signature, independent of gob's type
// descriptors and of future read/peer fields in Request. Hash values directly
// instead of allocating a second complete copy of a large mutation frame.
func signature(q Request) [32]byte {
	h := sha256.New()
	h.Write([]byte("VBS1-COMMIT"))
	var number [8]byte
	u64 := func(v uint64) { binary.LittleEndian.PutUint64(number[:], v); h.Write(number[:]) }
	data := func(v []byte) { u64(uint64(len(v))); h.Write(v) }
	if q.Expected {
		h.Write([]byte{1})
	} else {
		h.Write([]byte{0})
	}
	u64(q.Revision)
	u64(uint64(len(q.Compares)))
	for _, c := range q.Compares {
		data([]byte(c.Key))
		flag := byte(0)
		if c.HasExists {
			flag = 1
			if c.Exists {
				flag = 2
			}
		}
		h.Write([]byte{flag})
		if c.CompareValue {
			h.Write([]byte{1})
			data(c.Value)
		} else {
			h.Write([]byte{0})
		}
	}
	u64(uint64(len(q.Mutations)))
	for _, m := range q.Mutations {
		data([]byte(m.Key))
		data(m.Value)
		if m.Delete {
			h.Write([]byte{1})
		} else {
			h.Write([]byte{0})
		}
	}
	var out [32]byte
	copy(out[:], h.Sum(nil))
	return out
}
