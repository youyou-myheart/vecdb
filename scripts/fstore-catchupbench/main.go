// fstore-catchupbench measures peak durable write throughput against a live
// vector-server (vecdb + FStore) and the post-write HNSW catch-up / final
// record ANN visibility latency after writes stop.
package main

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"flag"
	"fmt"
	"math"
	"math/rand"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	pb "example.com/vector-storage/api/vectorstore/v1"
	sdk "example.com/vector-storage/sdk/go"
)

type catchupReport struct {
	Label                string  `json:"label"`
	Mode                 string  `json:"mode"`
	KeyMode              string  `json:"key_mode"`
	Partitions           int     `json:"partitions"`
	Dim                  int     `json:"dim"`
	Workers              int     `json:"workers"`
	BatchSize            int     `json:"batch_size"`
	Written              int64   `json:"written"`
	Errors               int64   `json:"errors"`
	BurstDurationMS      float64 `json:"burst_duration_ms"`
	WriteQPS             float64 `json:"write_qps"`
	RPCP50MS             float64 `json:"rpc_p50_ms"`
	RPCP95MS             float64 `json:"rpc_p95_ms"`
	RPCP99MS             float64 `json:"rpc_p99_ms"`
	PointGetOK           bool    `json:"point_get_ok"`
	PointGetLatencyUS    float64 `json:"point_get_latency_us"`
	IdxCaughtUp          int     `json:"idx_caught_up"`
	ANNVisible           int     `json:"ann_visible"`
	LastRecordANNMS      float64 `json:"last_record_ann_ms"`
	LastRecordIdxMS      float64 `json:"last_record_idx_ms"`
	FastestPartitionMS   float64 `json:"fastest_partition_ms"`
	AllPartsCaughtUpMS   float64 `json:"all_parts_caught_up_ms"`
	EffectiveHNSWRecPerS float64 `json:"effective_hnsw_rec_per_s"`
}

func partitionForID(id string, partitions int) int {
	h := sha256.Sum256([]byte(id))
	return int(binary.BigEndian.Uint64(h[:8]) % uint64(partitions))
}

func makePartitionSentinelIDs(prefix string, partitions int) []string {
	ids := make([]string, partitions)
	found := 0
	for i := 0; found < partitions; i++ {
		cand := fmt.Sprintf("%s-p-%d", prefix, i)
		p := partitionForID(cand, partitions)
		if ids[p] == "" {
			ids[p] = cand
			found++
		}
	}
	return ids
}

func unitVecs(n, dim int, seed int64) [][]float64 {
	rng := rand.New(rand.NewSource(seed))
	out := make([][]float64, n)
	for i := 0; i < n; i++ {
		v := make([]float64, dim)
		var norm float64
		for d := 0; d < dim; d++ {
			x := float64(float32(rng.NormFloat64()))
			v[d] = x
			norm += x * x
		}
		inv := 1.0 / math.Sqrt(norm)
		for d := 0; d < dim; d++ {
			v[d] = float64(float32(v[d] * inv))
		}
		out[i] = v
	}
	return out
}

func pct(sorted []int64, p float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(float64(len(sorted)-1) * p)
	return time.Duration(sorted[idx])
}

func main() {
	grpcAddr := flag.String("grpc-addr", "", "gRPC vector-server address")
	token := flag.String("token", "", "API_TOKEN")
	dim := flag.Int("dim", 128, "vector dimension")
	ef := flag.Int("ef", 64, "ANN ef_search for visibility probe")
	partitions := flag.Int("partitions", 8, "data partition count")
	mode := flag.String("mode", "batch", "write mode: single or batch")
	keyMode := flag.String("key-mode", "unique", "key distribution: unique or hot")
	hotKeys := flag.Int("hot-keys", 4096, "distinct keys when key-mode=hot")
	batchSize := flag.Int("batch-size", 256, "PutBatch size when mode=batch")
	workers := flag.Int("workers", 48, "concurrent writer goroutines")
	clientsN := flag.Int("clients", 8, "gRPC client connection pool size")
	dur := flag.Duration("duration", 5*time.Second, "unthrottled write burst duration")
	label := flag.String("label", "burst", "scenario label")
	catchupTimeout := flag.Duration("catchup-timeout", 90*time.Second, "max wait for HNSW catch-up")
	pollInterval := flag.Duration("poll-interval", 50*time.Millisecond, "ANN visibility poll interval")
	asJSON := flag.Bool("json", false, "output JSON report")
	flag.Parse()

	if *grpcAddr == "" || *token == "" {
		fmt.Fprintln(os.Stderr, "error: -grpc-addr and -token are required")
		os.Exit(2)
	}
	if *mode != "single" && *mode != "batch" {
		fmt.Fprintf(os.Stderr, "error: invalid -mode %q (expected single or batch)\n", *mode)
		os.Exit(2)
	}
	if *keyMode != "unique" && *keyMode != "hot" {
		fmt.Fprintf(os.Stderr, "error: invalid -key-mode %q (expected unique or hot)\n", *keyMode)
		os.Exit(2)
	}

	ctx := context.Background()
	clients := make([]*sdk.Client, max(1, *clientsN))
	for i := range clients {
		c, err := sdk.Dial(ctx, *grpcAddr, *token, sdk.Options{Timeout: 30 * time.Second})
		if err != nil {
			fmt.Fprintf(os.Stderr, "dial %s failed: %v\n", *grpcAddr, err)
			os.Exit(1)
		}
		defer c.Close()
		clients[i] = c
	}

	vecs := unitVecs(4096, *dim, 42)
	var seq, okWrites, errWrites atomic.Int64
	var firstErr atomic.Value
	recordErr := func(msg string) {
		if msg != "" && firstErr.Load() == nil {
			firstErr.CompareAndSwap(nil, msg)
		}
	}
	latPerW := make([][]int64, *workers)
	for i := range latPerW {
		latPerW[i] = make([]int64, 0, 2048)
	}

	// 1. Run unthrottled peak durable write burst.
	tStart := time.Now()
	deadline := tStart.Add(*dur)
	var wg sync.WaitGroup
	wg.Add(*workers)
	for w := 0; w < *workers; w++ {
		go func(wid int) {
			defer wg.Done()
			c := clients[wid%len(clients)]
			lats := latPerW[wid]
			for time.Now().Before(deadline) {
				t0 := time.Now()
				if *mode == "single" {
					n := seq.Add(1)
					id := fmt.Sprintf("%s-u-%08d", *label, n)
					if *keyMode == "hot" {
						id = fmt.Sprintf("%s-h-%05d", *label, n%int64(*hotKeys))
					}
					_, err := c.Put(ctx, &pb.PutRequest{
						Id:        id,
						RequestId: fmt.Sprintf("%s-r-%d", *label, n),
						Vector:    vecs[int(n)%len(vecs)],
						Payload:   map[string]string{"grp": fmt.Sprintf("g%d", n%8)},
					})
					lats = append(lats, time.Since(t0).Nanoseconds())
					if err != nil {
						recordErr(err.Error())
						errWrites.Add(1)
					} else {
						okWrites.Add(1)
					}
				} else {
					bs := *batchSize
					base := seq.Add(int64(bs)) - int64(bs)
					items := make([]*pb.PutRequest, bs)
					for i := 0; i < bs; i++ {
						n := base + int64(i) + 1
						id := fmt.Sprintf("%s-u-%08d", *label, n)
						if *keyMode == "hot" {
							id = fmt.Sprintf("%s-h-%05d", *label, n%int64(*hotKeys))
						}
						items[i] = &pb.PutRequest{
							Id:        id,
							RequestId: fmt.Sprintf("%s-r-%d", *label, n),
							Vector:    vecs[int(n)%len(vecs)],
							Payload:   map[string]string{"grp": fmt.Sprintf("g%d", n%8)},
						}
					}
					resp, err := c.PutBatch(ctx, &pb.PutBatchRequest{Items: items})
					lats = append(lats, time.Since(t0).Nanoseconds())
					if err != nil {
						recordErr(err.Error())
						errWrites.Add(int64(bs))
					} else {
						bad := 0
						for _, r := range resp.Results {
							if !r.Durable || r.Error != "" {
								recordErr(r.Error)
								bad++
							}
						}
						okWrites.Add(int64(len(resp.Results) - bad))
						errWrites.Add(int64(bad))
					}
				}
			}
			latPerW[wid] = lats
		}(w)
	}
	wg.Wait()
	burstDur := time.Since(tStart)

	var allLats []int64
	for _, s := range latPerW {
		allLats = append(allLats, s...)
	}
	sort.Slice(allLats, func(i, j int) bool { return allLats[i] < allLats[j] })
	totalWritten := okWrites.Load()
	qps := float64(totalWritten) / burstDur.Seconds()

	// 2. Write one unique unit-sphere sentinel to EVERY partition right at the stop-write boundary.
	sentinelIDs := makePartitionSentinelIDs("sentinel-"+*label, *partitions)
	sentinelVecs := unitVecs(*partitions, *dim, 99999)
	var lastSentinelID string
	var lastSentinelRev uint64
	for p := 0; p < *partitions; p++ {
		resp, err := clients[0].Put(ctx, &pb.PutRequest{
			Id:        sentinelIDs[p],
			RequestId: fmt.Sprintf("req-%s-p%d", *label, p),
			Vector:    sentinelVecs[p],
			Payload:   map[string]string{"sentinel": sentinelIDs[p]},
		})
		if err != nil {
			fmt.Fprintf(os.Stderr, "sentinel p=%d put failed: %v\n", p, err)
			os.Exit(1)
		}
		lastSentinelID = resp.GetToken().GetId()
		lastSentinelRev = resp.GetToken().GetRevision()
	}
	tStop := time.Now()

	// 3. Verify instant strong point-Get on the very last record right after stop.
	tGet0 := time.Now()
	gotRec, err := clients[0].Get(ctx, &pb.GetRequest{Id: lastSentinelID})
	getDur := time.Since(tGet0)
	getOK := err == nil && gotRec.GetId() == lastSentinelID && gotRec.GetRevision() == lastSentinelRev

	// 4. Poll normal ANN Search (without MinVisible) until every partition's final sentinel is readable via ANN.
	visibleANN := make([]time.Duration, *partitions)
	seenANN := make([]bool, *partitions)
	seenANNCount := 0
	visibleIdx := make([]time.Duration, *partitions)
	seenIdx := make([]bool, *partitions)
	seenIdxCount := 0
	lastIdx := *partitions - 1
	var lastANNAt, lastIdxAt time.Duration
	pollDeadline := tStop.Add(*catchupTimeout)

	for (seenANNCount < *partitions || seenIdxCount < *partitions) && time.Now().Before(pollDeadline) {
		for p := 0; p < *partitions; p++ {
			if !seenANN[p] {
				resp, err := clients[p%len(clients)].Search(ctx, &pb.SearchRequest{
					Vector:   sentinelVecs[p],
					K:        5,
					EfSearch: uint32(*ef),
				})
				if err == nil && len(resp.GetHits()) > 0 && resp.GetHits()[0].GetId() == sentinelIDs[p] && resp.GetHits()[0].GetDistance() < 1e-4 {
					seenANN[p] = true
					visibleANN[p] = time.Since(tStop)
					seenANNCount++
					if p == lastIdx {
						lastANNAt = visibleANN[p]
					}
					if !seenIdx[p] {
						seenIdx[p] = true
						visibleIdx[p] = visibleANN[p]
						seenIdxCount++
						if p == lastIdx {
							lastIdxAt = visibleIdx[p]
						}
					}
				}
			}
			if !seenIdx[p] {
				resp, err := clients[p%len(clients)].Search(ctx, &pb.SearchRequest{
					Vector: sentinelVecs[p],
					K:      1,
					Filter: map[string]string{"sentinel": sentinelIDs[p]},
					Exact:  true,
				})
				if err == nil && len(resp.GetHits()) > 0 && resp.GetHits()[0].GetId() == sentinelIDs[p] {
					seenIdx[p] = true
					visibleIdx[p] = time.Since(tStop)
					seenIdxCount++
					if p == lastIdx {
						lastIdxAt = visibleIdx[p]
					}
				}
			}
		}
		if seenANNCount < *partitions || seenIdxCount < *partitions {
			time.Sleep(*pollInterval)
		}
	}

	var minVis, maxVis time.Duration
	if seenIdxCount > 0 {
		minVis = time.Hour
		for p := 0; p < *partitions; p++ {
			if seenIdx[p] {
				if visibleIdx[p] < minVis {
					minVis = visibleIdx[p]
				}
				if visibleIdx[p] > maxVis {
					maxVis = visibleIdx[p]
				}
			}
		}
	}
	totalWall := burstDur + maxVis
	effHNSWRate := float64(totalWritten+int64(*partitions)) / totalWall.Seconds()
	p50, p95, p99 := pct(allLats, 0.50), pct(allLats, 0.95), pct(allLats, 0.99)

	rep := catchupReport{
		Label:                *label,
		Mode:                 *mode,
		KeyMode:              *keyMode,
		Partitions:           *partitions,
		Dim:                  *dim,
		Workers:              *workers,
		BatchSize:            *batchSize,
		Written:              totalWritten,
		Errors:               errWrites.Load(),
		BurstDurationMS:      float64(burstDur.Microseconds()) / 1000.0,
		WriteQPS:             qps,
		RPCP50MS:             float64(p50.Microseconds()) / 1000.0,
		RPCP95MS:             float64(p95.Microseconds()) / 1000.0,
		RPCP99MS:             float64(p99.Microseconds()) / 1000.0,
		PointGetOK:           getOK,
		PointGetLatencyUS:    float64(getDur.Nanoseconds()) / 1000.0,
		IdxCaughtUp:          seenIdxCount,
		ANNVisible:           seenANNCount,
		LastRecordANNMS:      float64(lastANNAt.Microseconds()) / 1000.0,
		LastRecordIdxMS:      float64(lastIdxAt.Microseconds()) / 1000.0,
		FastestPartitionMS:   float64(minVis.Microseconds()) / 1000.0,
		AllPartsCaughtUpMS:   float64(maxVis.Microseconds()) / 1000.0,
		EffectiveHNSWRecPerS: effHNSWRate,
	}

	if *asJSON {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		_ = enc.Encode(rep)
	} else {
		fmt.Printf("RESULT[%s]: mode=%s key_mode=%s partitions=%d workers=%d batch=%d | written=%d errs=%d dur=%s | WRITE_QPS=%.0f/s | RPC_P50=%s RPC_P99=%s\n",
			rep.Label, rep.Mode, rep.KeyMode, rep.Partitions, rep.Workers, rep.BatchSize,
			rep.Written, rep.Errors, burstDur.Round(time.Millisecond),
			rep.WriteQPS, p50.Round(time.Microsecond), p99.Round(time.Microsecond))
		fmt.Printf("CATCHUP[%s]: point_get_ok=%v (%s) | idx_caught_up=%d/%d ann_visible=%d/%d | last_record_ANN=%s (idx=%s) | fastest_part=%s | all_parts_caught_up=%s | eff_HNSW_index_rate=%.0f rec/s\n",
			rep.Label, rep.PointGetOK, getDur.Round(time.Microsecond),
			rep.IdxCaughtUp, rep.Partitions, rep.ANNVisible, rep.Partitions,
			lastANNAt.Round(time.Millisecond), lastIdxAt.Round(time.Millisecond),
			minVis.Round(time.Millisecond), maxVis.Round(time.Millisecond), rep.EffectiveHNSWRecPerS)
	}

	if rep.Errors > 0 || !rep.PointGetOK || rep.IdxCaughtUp < rep.Partitions || rep.ANNVisible < rep.Partitions {
		if msg, ok := firstErr.Load().(string); ok && msg != "" {
			fmt.Fprintf(os.Stderr, "first write error: %s\n", msg)
		}
		os.Exit(1)
	}
}
