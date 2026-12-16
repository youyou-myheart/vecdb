package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	pb "example.com/vector-storage/api/vectorstore/v1"
	"example.com/vector-storage/internal/vector"
	sdk "example.com/vector-storage/sdk/go"
)

func runRemoteSuite(ctx context.Context, cfg benchConfig, recs []vector.Record, queries [][]float64) ([]scenarioResult, error) {
	if cfg.grpcAddr == "" || cfg.httpAddr == "" || cfg.token == "" {
		return nil, errors.New("mode=remote requires -grpc-addr, -http-addr, and -token")
	}

	numClients := max(1, cfg.clients)
	clients := make([]*sdk.Client, numClients)
	for i := 0; i < numClients; i++ {
		c, err := sdk.Dial(ctx, cfg.grpcAddr, cfg.token, sdk.Options{Timeout: 30 * time.Second})
		if err != nil {
			for j := 0; j < i; j++ {
				_ = clients[j].Close()
			}
			return nil, fmt.Errorf("dial grpc %s: %w", cfg.grpcAddr, err)
		}
		defer c.Close()
		clients[i] = c
	}

	if cfg.verifyOnly {
		rec, err := clients[0].Get(ctx, &pb.GetRequest{Id: "e2ebench-marker"})
		if err != nil {
			return nil, fmt.Errorf("post-restart Get(e2ebench-marker): %w", err)
		}
		resp, err := clients[0].Search(ctx, &pb.SearchRequest{
			Vector:   rec.GetVector(),
			K:        5,
			EfSearch: uint32(cfg.ef),
		})
		if err != nil || len(resp.GetHits()) == 0 {
			return nil, fmt.Errorf("post-restart Search: hits=%d err=%v", len(resp.GetHits()), err)
		}
		fmt.Printf("PASS post-SIGKILL recovery on vecdb+FStore: Get(e2ebench-marker rev=%d) & Search(hits=%d top=%s dist=%.4f)\n",
			rec.GetRevision(), len(resp.GetHits()), resp.GetHits()[0].GetId(), resp.GetHits()[0].GetDistance())
		return nil, nil
	}

	// 1. Seed dataset durably into live vector-server (vecdb -> FStore Blob Journal + FHA).
	seedWorkers := min(64, max(16, cfg.workers/2))
	var seedIdx, seedErrs atomic.Int64
	var lastTokMu sync.Mutex
	var lastTok *pb.Token
	tSeed := time.Now()
	var swg sync.WaitGroup
	swg.Add(seedWorkers)
	for w := 0; w < seedWorkers; w++ {
		go func(wid int) {
			defer swg.Done()
			c := clients[wid%numClients]
			for {
				i := int(seedIdx.Add(1) - 1)
				if i >= len(recs) {
					return
				}
				r := recs[i]
				resp, err := c.Put(ctx, &pb.PutRequest{
					Id:        r.ID,
					RequestId: fmt.Sprintf("e2e-seed-%06d", i),
					Vector:    r.Vector,
					Payload:   r.Payload,
				})
				if err != nil {
					seedErrs.Add(1)
					continue
				}
				if i == len(recs)-1 {
					lastTokMu.Lock()
					lastTok = resp.GetToken()
					lastTokMu.Unlock()
				}
			}
		}(w)
	}
	swg.Wait()
	seedDur := time.Since(tSeed)
	if seedErrs.Load() > 0 {
		return nil, fmt.Errorf("durable FStore seed had %d errors", seedErrs.Load())
	}

	// Force HNSW sync up to the last seeded token via MinVisible, then trigger durable FStore Checkpoint.
	if lastTok != nil {
		if _, err := clients[0].Search(ctx, &pb.SearchRequest{
			Vector:     queries[0],
			K:          1,
			EfSearch:   uint32(cfg.ef),
			MinVisible: lastTok,
		}); err != nil {
			return nil, fmt.Errorf("post-seed MinVisible sync: %w", err)
		}
	}
	tCP := time.Now()
	if _, err := clients[0].Checkpoint(ctx, &pb.Empty{}); err != nil {
		return nil, fmt.Errorf("durable FStore Checkpoint: %w", err)
	}
	cpDur := time.Since(tCP)
	fmt.Printf("=== vecdb+FStore Seed %d records (%d writers): %.0f writes/s (%s) | Durable FStore Checkpoint: %s ===\n",
		len(recs), seedWorkers, float64(len(recs))/seedDur.Seconds(), seedDur.Round(time.Millisecond), cpDur.Round(time.Millisecond))

	// Prepare HTTP Keep-Alive client and pre-encoded search payloads.
	tr := &http.Transport{
		MaxIdleConns:        512,
		MaxIdleConnsPerHost: 512,
		MaxConnsPerHost:     512,
		IdleConnTimeout:     60 * time.Second,
	}
	httpClient := &http.Client{Transport: tr, Timeout: 30 * time.Second}
	qLen := len(queries)
	rare := map[string]string{"rare": "0"}
	annBodies := make([][]byte, qLen)
	filtBodies := make([][]byte, qLen)
	for i, qv := range queries {
		annBodies[i], _ = json.Marshal(vector.Search{Vector: qv, K: 10, EFSearch: cfg.ef})
		filtBodies[i], _ = json.Marshal(vector.Search{Vector: qv, K: 10, Filter: rare})
	}
	searchURL := "http://" + cfg.httpAddr + "/v1/search"
	postSearch := func(body []byte) error {
		req, err := http.NewRequest(http.MethodPost, searchURL, bytes.NewReader(body))
		if err != nil {
			return err
		}
		req.Header.Set("Authorization", "Bearer "+cfg.token)
		req.Header.Set("Content-Type", "application/json")
		resp, err := httpClient.Do(req)
		if err != nil {
			return err
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return fmt.Errorf("http search status %d", resp.StatusCode)
		}
		return nil
	}

	var wSeq, bSeq, mSeq atomic.Int64
	writeWorkers := max(1, cfg.writeWorkers)
	batchSize := max(1, cfg.writeBatchSize)
	batchWorkers := max(1, cfg.writeBatchWorkers)

	runBatchWrite := func() scenarioResult {
		r := runPaced(fmt.Sprintf("fstore+grpc: Durable PutBatch (x%d, vecs/s)", batchSize), 0, batchWorkers, cfg.duration, func(w, s int) error {
			base := bSeq.Add(int64(batchSize)) - int64(batchSize)
			items := make([]*pb.PutRequest, batchSize)
			for i := 0; i < batchSize; i++ {
				n := base + int64(i) + 1
				idx := int(n) % qLen
				items[i] = &pb.PutRequest{
					Id:        fmt.Sprintf("bw-%05d", n%4096),
					RequestId: fmt.Sprintf("fstore-bw-%d", n),
					Vector:    queries[idx],
					Payload:   map[string]string{"cluster": fmt.Sprintf("c%d", idx%2), "rare": "1"},
				}
			}
			resp, err := clients[w%numClients].PutBatch(ctx, &pb.PutBatchRequest{Items: items})
			if err != nil {
				return err
			}
			if len(resp.Results) != batchSize {
				return fmt.Errorf("short PutBatch response: %d != %d", len(resp.Results), batchSize)
			}
			for _, ir := range resp.Results {
				if !ir.Durable || ir.Error != "" {
					return fmt.Errorf("batch item failed: %s", ir.Error)
				}
			}
			return nil
		})
		// Report effective durable vector write throughput (vectors/s), while
		// latencies reflect per-PutBatch RPC latency.
		r.ActualQPS *= float64(batchSize)
		r.Total *= int64(batchSize)
		return r
	}

	runSingleWrite := func() scenarioResult {
		return runPaced(fmt.Sprintf("fstore+grpc: Durable Single Put (%dw)", writeWorkers), 0, writeWorkers, cfg.duration, func(w, s int) error {
			n := wSeq.Add(1)
			idx := int(n) % qLen
			_, err := clients[w%numClients].Put(ctx, &pb.PutRequest{
				Id:        fmt.Sprintf("hot-%05d", n%4096),
				RequestId: fmt.Sprintf("fstore-w-%d", n),
				Vector:    queries[idx],
				Payload:   map[string]string{"cluster": fmt.Sprintf("c%d", idx%2), "rare": "1"},
			})
			return err
		})
	}

	var results []scenarioResult
	if cfg.writeOnly {
		results = []scenarioResult{
			runSingleWrite(),
			runBatchWrite(),
		}
	} else {
		results = []scenarioResult{
			runPaced(fmt.Sprintf("fstore+grpc: Primary ANN Search (ef=%d)", cfg.ef), cfg.qps, cfg.workers, cfg.duration, func(w, s int) error {
				idx := (w*17 + s) % qLen
				_, err := clients[w%numClients].Search(ctx, &pb.SearchRequest{
					Vector:   queries[idx],
					K:        10,
					EfSearch: uint32(cfg.ef),
				})
				return err
			}),
			runPaced("fstore+grpc: Primary Filtered-Exact (rare=0)", cfg.qps, cfg.workers, cfg.duration, func(w, s int) error {
				idx := (w*17 + s) % qLen
				_, err := clients[w%numClients].Search(ctx, &pb.SearchRequest{
					Vector: queries[idx],
					K:      10,
					Filter: rare,
				})
				return err
			}),
			runPaced("fstore+grpc: Primary Point Get (FStore state)", cfg.qps, cfg.workers, cfg.duration, func(w, s int) error {
				id := recs[(w*17+s)%len(recs)].ID
				_, err := clients[w%numClients].Get(ctx, &pb.GetRequest{Id: id})
				return err
			}),
			runPaced(fmt.Sprintf("fstore+http: Primary ANN Search (ef=%d)", cfg.ef), cfg.qps, cfg.workers, cfg.duration, func(w, s int) error {
				return postSearch(annBodies[(w*17+s)%qLen])
			}),
			runPaced("fstore+http: Primary Filtered-Exact (rare=0)", cfg.qps, cfg.workers, cfg.duration, func(w, s int) error {
				return postSearch(filtBodies[(w*17+s)%qLen])
			}),
			runSingleWrite(),
			runBatchWrite(),
			runPaced("fstore+grpc: Mixed 99%R/1%W (real FStore Journal)", cfg.qps, cfg.workers, cfg.duration, func(w, s int) error {
				idx := (w*17 + s) % qLen
				if s%100 == 0 {
					n := mSeq.Add(1)
					_, err := clients[w%numClients].Put(ctx, &pb.PutRequest{
						Id:        fmt.Sprintf("mix-%05d", n%4096),
						RequestId: fmt.Sprintf("fstore-mix-%d", n),
						Vector:    queries[idx],
						Payload:   map[string]string{"cluster": fmt.Sprintf("c%d", idx%2), "rare": "1"},
					})
					return err
				}
				_, err := clients[w%numClients].Search(ctx, &pb.SearchRequest{
					Vector:   queries[idx],
					K:        10,
					EfSearch: uint32(cfg.ef),
				})
				return err
			}),
		}
	}

	// Write final durable marker into FStore before SIGKILL recovery verification.
	marker := make([]float64, cfg.dim)
	marker[0] = 3.0
	if _, err := clients[0].Put(ctx, &pb.PutRequest{
		Id:        "e2ebench-marker",
		RequestId: "e2ebench-marker-req",
		Vector:    marker,
		Payload:   map[string]string{"verified": "yes"},
	}); err != nil {
		return nil, fmt.Errorf("write e2ebench-marker: %w", err)
	}
	return results, nil
}
