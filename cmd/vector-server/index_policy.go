package main

import (
	"fmt"
	"os"
	"strconv"
	"time"

	"example.com/vector-storage/internal/vector"
)

func indexPolicyFromEnv() (vector.IndexPolicy, error) {
	var policy vector.IndexPolicy
	if raw := os.Getenv("HNSW_EXACT_THRESHOLD"); raw != "" {
		threshold, err := strconv.Atoi(raw)
		if err != nil || threshold < 0 {
			return policy, fmt.Errorf("HNSW_EXACT_THRESHOLD must be a non-negative integer")
		}
		policy.ExactThreshold = &threshold
	}

	recall := vector.DefaultRecallPolicy()
	if raw := os.Getenv("HNSW_RECALL_TARGET"); raw != "" {
		value, err := strconv.ParseFloat(raw, 64)
		if err != nil || !(value >= 0 && value <= 1) {
			return policy, fmt.Errorf("HNSW_RECALL_TARGET must be between 0 and 1")
		}
		recall.Target = value
	}
	if raw := os.Getenv("HNSW_RECALL_CONSECUTIVE"); raw != "" {
		value, err := strconv.Atoi(raw)
		if err != nil || value < 1 {
			return policy, fmt.Errorf("HNSW_RECALL_CONSECUTIVE must be a positive integer")
		}
		recall.Consecutive = value
	}
	if raw := os.Getenv("HNSW_RECALL_INTERVAL"); raw != "" {
		value, err := time.ParseDuration(raw)
		if err != nil || value <= 0 {
			return policy, fmt.Errorf("HNSW_RECALL_INTERVAL must be a positive duration")
		}
		recall.Interval = value
	}
	if raw := os.Getenv("HNSW_RECALL_COOLDOWN"); raw != "" {
		value, err := time.ParseDuration(raw)
		if err != nil || value <= 0 {
			return policy, fmt.Errorf("HNSW_RECALL_COOLDOWN must be a positive duration")
		}
		recall.Cooldown = value
	}
	if raw := os.Getenv("HNSW_METRIC"); raw != "" {
		switch raw {
		case vector.MetricL2, vector.MetricIP, vector.MetricCosine:
			policy.Metric = raw
		default:
			return policy, fmt.Errorf("HNSW_METRIC must be one of l2, ip, cosine")
		}
	}
	if raw := os.Getenv("HNSW_QUANTIZATION"); raw != "" {
		switch raw {
		case vector.QuantF64, vector.QuantF32, vector.QuantSQ8, vector.QuantBQ:
			policy.Quantization = raw
		default:
			return policy, fmt.Errorf("HNSW_QUANTIZATION must be one of f64, f32, sq8, bq")
		}
	}
	if raw := os.Getenv("HNSW_GROWING_FLAT"); raw != "" {
		enabled, err := strconv.ParseBool(raw)
		if err != nil {
			return policy, fmt.Errorf("HNSW_GROWING_FLAT must be a boolean")
		}
		policy.GrowingFlat = enabled
	}
	policy.Recall = &recall
	return policy, nil
}
