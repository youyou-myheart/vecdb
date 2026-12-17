package vector

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"math"
	"math/rand"
	"os"
	"sort"

	"example.com/vector-storage/internal/ann"
)

const (
	SegmentFormatV1 = "vecdb-seg-v1"

	segmentHeaderMagic = "VSEG0001"
	segmentFooterMagic = "VSEGEND1"
	segmentHeaderSize  = 128
	segmentFooterSize  = 40
	segmentAlign       = 64
)

type segmentHeader struct {
	Version        uint32
	Dimension      uint32
	Metric         string
	Quantization   string
	SegmentID      uint64
	NodeCount      uint64
	GraphOffset    uint64
	GraphLength    uint64
	VecOffset      uint64
	VecLength      uint64
	MetaOffset     uint64
	MetaLength     uint64
	M              uint16
	EFConstruction uint16
}

func alignUp64(n uint64) uint64 {
	rem := n % segmentAlign
	if rem == 0 {
		return n
	}
	return n + (segmentAlign - rem)
}

func encodeMetricCode(m string) (uint32, error) {
	switch m {
	case "", MetricL2:
		return 0, nil
	case MetricIP:
		return 1, nil
	case MetricCosine:
		return 2, nil
	default:
		return 0, fmt.Errorf("unsupported segment metric: %q", m)
	}
}

func decodeMetricCode(c uint32) (string, error) {
	switch c {
	case 0:
		return MetricL2, nil
	case 1:
		return MetricIP, nil
	case 2:
		return MetricCosine, nil
	default:
		return "", fmt.Errorf("unknown segment metric code: %d", c)
	}
}

func encodeQuantCode(q string) (uint32, error) {
	switch q {
	case QuantNone, QuantF64:
		return 0, nil
	case QuantF32:
		return 1, nil
	case QuantSQ8:
		return 2, nil
	case QuantBQ:
		return 3, nil
	default:
		return 0, fmt.Errorf("unsupported segment quantization: %q", q)
	}
}

func decodeQuantCode(c uint32) (string, error) {
	switch c {
	case 0:
		return QuantF64, nil
	case 1:
		return QuantF32, nil
	case 2:
		return QuantSQ8, nil
	case 3:
		return QuantBQ, nil
	default:
		return "", fmt.Errorf("unknown segment quantization code: %d", c)
	}
}

func encodeSegmentHeader(h segmentHeader) ([]byte, error) {
	mc, err := encodeMetricCode(h.Metric)
	if err != nil {
		return nil, err
	}
	qc, err := encodeQuantCode(h.Quantization)
	if err != nil {
		return nil, err
	}
	buf := make([]byte, segmentHeaderSize)
	copy(buf[0:8], segmentHeaderMagic)
	binary.LittleEndian.PutUint32(buf[8:12], h.Version)
	binary.LittleEndian.PutUint32(buf[12:16], h.Dimension)
	binary.LittleEndian.PutUint32(buf[16:20], mc)
	binary.LittleEndian.PutUint32(buf[20:24], qc)
	binary.LittleEndian.PutUint64(buf[24:32], h.SegmentID)
	binary.LittleEndian.PutUint64(buf[32:40], h.NodeCount)
	binary.LittleEndian.PutUint64(buf[40:48], h.GraphOffset)
	binary.LittleEndian.PutUint64(buf[48:56], h.GraphLength)
	binary.LittleEndian.PutUint64(buf[56:64], h.VecOffset)
	binary.LittleEndian.PutUint64(buf[64:72], h.VecLength)
	binary.LittleEndian.PutUint64(buf[72:80], h.MetaOffset)
	binary.LittleEndian.PutUint64(buf[80:88], h.MetaLength)
	binary.LittleEndian.PutUint16(buf[88:90], h.M)
	binary.LittleEndian.PutUint16(buf[90:92], h.EFConstruction)
	binary.LittleEndian.PutUint32(buf[92:96], crc32.ChecksumIEEE(buf[0:92]))
	return buf, nil
}

func decodeSegmentHeader(buf []byte, totalLen uint64) (segmentHeader, error) {
	if len(buf) < segmentHeaderSize {
		return segmentHeader{}, errors.New("truncated segment header")
	}
	if string(buf[0:8]) != segmentHeaderMagic {
		return segmentHeader{}, errors.New("invalid segment magic")
	}
	if crc32.ChecksumIEEE(buf[0:92]) != binary.LittleEndian.Uint32(buf[92:96]) {
		return segmentHeader{}, errors.New("segment header crc mismatch")
	}
	ver := binary.LittleEndian.Uint32(buf[8:12])
	if ver != 1 {
		return segmentHeader{}, fmt.Errorf("unsupported segment version %d", ver)
	}
	metric, err := decodeMetricCode(binary.LittleEndian.Uint32(buf[16:20]))
	if err != nil {
		return segmentHeader{}, err
	}
	quant, err := decodeQuantCode(binary.LittleEndian.Uint32(buf[20:24]))
	if err != nil {
		return segmentHeader{}, err
	}
	h := segmentHeader{
		Version:        ver,
		Dimension:      binary.LittleEndian.Uint32(buf[12:16]),
		Metric:         metric,
		Quantization:   quant,
		SegmentID:      binary.LittleEndian.Uint64(buf[24:32]),
		NodeCount:      binary.LittleEndian.Uint64(buf[32:40]),
		GraphOffset:    binary.LittleEndian.Uint64(buf[40:48]),
		GraphLength:    binary.LittleEndian.Uint64(buf[48:56]),
		VecOffset:      binary.LittleEndian.Uint64(buf[56:64]),
		VecLength:      binary.LittleEndian.Uint64(buf[64:72]),
		MetaOffset:     binary.LittleEndian.Uint64(buf[72:80]),
		MetaLength:     binary.LittleEndian.Uint64(buf[80:88]),
		M:              binary.LittleEndian.Uint16(buf[88:90]),
		EFConstruction: binary.LittleEndian.Uint16(buf[90:92]),
	}
	if h.Dimension < 1 || h.Dimension > 4096 || h.M < 2 || h.M > 64 {
		return segmentHeader{}, errors.New("invalid segment dimensions or parameters")
	}
	if totalLen < segmentHeaderSize+segmentFooterSize {
		return segmentHeader{}, errors.New("truncated segment file")
	}
	payloadLimit := totalLen - segmentFooterSize
	checkRange := func(off, length uint64) bool {
		if length == 0 {
			return off <= payloadLimit
		}
		return off >= segmentHeaderSize && off <= payloadLimit && length <= payloadLimit-off
	}
	if !checkRange(h.GraphOffset, h.GraphLength) || !checkRange(h.VecOffset, h.VecLength) || !checkRange(h.MetaOffset, h.MetaLength) {
		return segmentHeader{}, errors.New("segment section out of bounds")
	}
	return h, nil
}

// BuildSealedSegmentBytes constructs a compact, deduplicated binary .vseg file
// from live records. Deleted records are physically stripped.
func BuildSealedSegmentBytes(segID uint64, dim int, cfg IndexConfig, records []Record) ([]byte, error) {
	if dim < 1 || dim > 4096 {
		return nil, errors.New("invalid segment dimension")
	}
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	// Filter live records and deduplicate by highest revision.
	liveByID := make(map[string]Record, len(records))
	for _, r := range records {
		if r.ID == "" || r.Revision == 0 {
			return nil, errors.New("invalid record in segment build")
		}
		if prev, ok := liveByID[r.ID]; !ok || r.Revision > prev.Revision {
			liveByID[r.ID] = r
		}
	}
	live := make([]Record, 0, len(liveByID))
	for _, r := range liveByID {
		if r.Deleted {
			continue
		}
		if err := ValidateVector(r.Vector, dim); err != nil {
			return nil, err
		}
		live = append(live, r)
	}
	// Deterministic shuffle for balanced cross-cluster HNSW connectivity.
	sort.Slice(live, func(a, b int) bool { return live[a].ID < live[b].ID })
	rand.New(rand.NewSource(42)).Shuffle(len(live), func(a, b int) { live[a], live[b] = live[b], live[a] })

	graph, err := ann.NewWithMetric(dim, cfg.M, cfg.EFConstruction, cfg.Metric)
	if err != nil {
		return nil, err
	}
	defer graph.Close()

	var vecBuf bytes.Buffer
	var metaBuf bytes.Buffer
	var u32 [4]byte
	var u64 [8]byte
	binary.LittleEndian.PutUint32(u32[:], uint32(len(live)))
	metaBuf.Write(u32[:])
	binary.LittleEndian.PutUint32(u32[:], 0) // reserved flags
	metaBuf.Write(u32[:])

	quant := cfg.Quantization
	if quant == QuantNone {
		quant = QuantF64
	}
	for idx, r := range live {
		label := uint64(idx + 1)
		v32 := graphFloat32Vector(cfg.Metric, r.Vector)
		if err := graph.Add(label, v32); err != nil {
			return nil, err
		}
		switch quant {
		case QuantF64:
			for _, x := range r.Vector {
				binary.LittleEndian.PutUint64(u64[:], math.Float64bits(x))
				vecBuf.Write(u64[:])
			}
		case QuantSQ8:
			qv := quantizeSQ8Float32(v32)
			binary.LittleEndian.PutUint32(u32[:], math.Float32bits(qv.min))
			vecBuf.Write(u32[:])
			binary.LittleEndian.PutUint32(u32[:], math.Float32bits(qv.scale))
			vecBuf.Write(u32[:])
			vecBuf.Write(qv.codes)
		case QuantBQ:
			bv := quantizeBQFloat32(v32)
			vecBuf.Write(encodeBQBytes(bv))
		case QuantF32:
			// Stored once in C++ mmap graph; zero duplication in vector section.
		}
		// Encode record metadata (ID, Revision, sorted Payload KV pairs).
		binary.LittleEndian.PutUint64(u64[:], r.Revision)
		metaBuf.Write(u64[:])
		binary.LittleEndian.PutUint32(u32[:], uint32(len(r.ID)))
		metaBuf.Write(u32[:])
		metaBuf.WriteString(r.ID)
		keys := make([]string, 0, len(r.Payload))
		for k := range r.Payload {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		binary.LittleEndian.PutUint32(u32[:], uint32(len(keys)))
		metaBuf.Write(u32[:])
		for _, k := range keys {
			v := r.Payload[k]
			binary.LittleEndian.PutUint32(u32[:], uint32(len(k)))
			metaBuf.Write(u32[:])
			metaBuf.WriteString(k)
			binary.LittleEndian.PutUint32(u32[:], uint32(len(v)))
			metaBuf.Write(u32[:])
			metaBuf.WriteString(v)
		}
	}

	graphBytes, err := graph.Export()
	if err != nil {
		return nil, err
	}

	graphOff := uint64(segmentHeaderSize)
	graphLen := uint64(len(graphBytes))
	vecOff := alignUp64(graphOff + graphLen)
	vecLen := uint64(vecBuf.Len())
	metaOff := alignUp64(vecOff + vecLen)
	metaLen := uint64(metaBuf.Len())
	bodyEnd := alignUp64(metaOff + metaLen)
	totalLen := bodyEnd + segmentFooterSize

	hdr, err := encodeSegmentHeader(segmentHeader{
		Version:        1,
		Dimension:      uint32(dim),
		Metric:         cfg.Metric,
		Quantization:   quant,
		SegmentID:      segID,
		NodeCount:      uint64(len(live)),
		GraphOffset:    graphOff,
		GraphLength:    graphLen,
		VecOffset:      vecOff,
		VecLength:      vecLen,
		MetaOffset:     metaOff,
		MetaLength:     metaLen,
		M:              uint16(cfg.M),
		EFConstruction: uint16(cfg.EFConstruction),
	})
	if err != nil {
		return nil, err
	}

	out := make([]byte, totalLen)
	copy(out[0:segmentHeaderSize], hdr)
	copy(out[graphOff:graphOff+graphLen], graphBytes)
	if vecLen > 0 {
		copy(out[vecOff:vecOff+vecLen], vecBuf.Bytes())
	}
	copy(out[metaOff:metaOff+metaLen], metaBuf.Bytes())

	sum := sha256.Sum256(out[:bodyEnd])
	copy(out[bodyEnd:bodyEnd+32], sum[:])
	copy(out[bodyEnd+32:totalLen], segmentFooterMagic)
	return out, nil
}

// WriteSealedSegmentFile writes a .vseg file atomically to path.
func WriteSealedSegmentFile(path string, data []byte) error {
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return nil
}

func verifySegmentBytes(data []byte) (segmentHeader, error) {
	if len(data) < segmentHeaderSize+segmentFooterSize {
		return segmentHeader{}, errors.New("truncated segment file")
	}
	bodyEnd := len(data) - segmentFooterSize
	if string(data[bodyEnd+32:]) != segmentFooterMagic {
		return segmentHeader{}, errors.New("invalid segment footer magic")
	}
	wantSum := sha256.Sum256(data[:bodyEnd])
	if !bytes.Equal(wantSum[:], data[bodyEnd:bodyEnd+32]) {
		return segmentHeader{}, errors.New("segment sha256 checksum mismatch")
	}
	return decodeSegmentHeader(data[:segmentHeaderSize], uint64(len(data)))
}
