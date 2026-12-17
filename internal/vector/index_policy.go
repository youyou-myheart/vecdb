package vector

import "errors"

// IndexPolicy configures the serving process. Replicas can use different query
// strategies over identical persisted graphs, checkpoints and journal deltas.
type IndexPolicy struct {
	ExactThreshold *int
	Recall         *RecallPolicy
	Metric         string
	Quantization   string
	GrowingFlat    bool
}

func (p IndexPolicy) Validate() error {
	if p.ExactThreshold != nil && *p.ExactThreshold < 0 {
		return errors.New("HNSW_EXACT_THRESHOLD must be nonnegative")
	}
	if !validMetric(p.Metric) {
		return errors.New("HNSW_METRIC must be one of l2, ip, cosine")
	}
	if !validQuantization(p.Quantization) {
		return errors.New("HNSW_QUANTIZATION must be one of f64, f32, sq8")
	}
	if p.Recall != nil {
		return p.Recall.Validate()
	}
	return nil
}

func (p IndexPolicy) indexConfig() IndexConfig {
	cfg := DefaultIndexConfig()
	if p.Metric != "" && p.Metric != MetricL2 {
		cfg.Metric = p.Metric
	}
	if p.Quantization != "" && p.Quantization != QuantF64 {
		cfg.Quantization = p.Quantization
	}
	return cfg
}

func (p IndexPolicy) clone() IndexPolicy {
	if p.ExactThreshold != nil {
		threshold := *p.ExactThreshold
		p.ExactThreshold = &threshold
	}
	if p.Recall != nil {
		recall := *p.Recall
		p.Recall = &recall
	}
	return p
}

func (p IndexPolicy) exactThreshold(dimension int) int {
	if p.ExactThreshold != nil {
		return *p.ExactThreshold
	}
	if dimension == 64 {
		return 4096
	}
	return DefaultIndexConfig().ExactThreshold
}

// Install after any startup snapshot has been restored, before queries begin.
// Rebuilds and replayed resets replace only graph contents on this instance.
func (s *Service) setIndexPolicy(p IndexPolicy) {
	s.policy = p
	s.Index.exactThreshold = p.exactThreshold(s.Index.dimension)
	if p.GrowingFlat {
		s.Index.EnableGrowingFlat(64)
	}
}
