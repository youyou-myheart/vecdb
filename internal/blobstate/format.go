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
func encode(v any) ([]byte, error) {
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
func decodeFrame(r io.Reader) (frame, error) {
	var h [12]byte
	if _, err := io.ReadFull(r, h[:]); err != nil {
		return frame{}, err
	}
	n := binary.LittleEndian.Uint32(h[4:])
	if string(h[:4]) != "VBS1" || n == 0 || n > maxFrame {
		return frame{}, ErrCorrupt
	}
	b := make([]byte, n)
	if _, err := io.ReadFull(r, b); err != nil {
		return frame{}, err
	}
	if crc32.Checksum(b, crcTable) != binary.LittleEndian.Uint32(h[8:]) {
		return frame{}, ErrCorrupt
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
