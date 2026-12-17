package vector

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
)

const (
	FilterOpEq       = "eq"
	FilterOpNe       = "ne"
	FilterOpGt       = "gt"
	FilterOpGte      = "gte"
	FilterOpLt       = "lt"
	FilterOpLte      = "lte"
	FilterOpIn       = "in"
	FilterOpContains = "contains"
	FilterOpPrefix   = "prefix"
)

// FilterClause defines a structured metadata predicate evaluated alongside
// the legacy exact-match Search.Filter map. Numeric operators (gt/gte/lt/lte)
// compare as float64 when both operands parse as finite numbers and fall back
// to lexicographical string comparison (compatible with ISO-8601 timestamps).
type FilterClause struct {
	Field  string   `json:"field"`
	Op     string   `json:"op"`
	Value  string   `json:"value,omitempty"`
	Values []string `json:"values,omitempty"`
}

func validateFilterClauses(clauses []FilterClause) error {
	for idx, c := range clauses {
		if strings.TrimSpace(c.Field) == "" {
			return fmt.Errorf("filter_clauses[%d]: field is required", idx)
		}
		switch strings.ToLower(strings.TrimSpace(c.Op)) {
		case FilterOpEq, FilterOpNe, FilterOpGt, FilterOpGte, FilterOpLt, FilterOpLte, FilterOpContains, FilterOpPrefix:
		case FilterOpIn:
			if len(c.Values) == 0 {
				return fmt.Errorf("filter_clauses[%d]: 'in' operator requires non-empty values", idx)
			}
		default:
			return fmt.Errorf("filter_clauses[%d]: unsupported op %q", idx, c.Op)
		}
	}
	return nil
}

func comparePayloadValues(actual, target string) int {
	aNum, aErr := strconv.ParseFloat(strings.TrimSpace(actual), 64)
	bNum, bErr := strconv.ParseFloat(strings.TrimSpace(target), 64)
	if aErr == nil && bErr == nil && !math.IsNaN(aNum) && !math.IsNaN(bNum) && !math.IsInf(aNum, 0) && !math.IsInf(bNum, 0) {
		switch {
		case aNum < bNum:
			return -1
		case aNum > bNum:
			return 1
		default:
			return 0
		}
	}
	return strings.Compare(actual, target)
}

func matchFilterClause(payload map[string]string, c FilterClause) bool {
	actual, ok := payload[c.Field]
	switch strings.ToLower(strings.TrimSpace(c.Op)) {
	case FilterOpEq:
		return ok && actual == c.Value
	case FilterOpNe:
		return !ok || actual != c.Value
	case FilterOpGt:
		return ok && comparePayloadValues(actual, c.Value) > 0
	case FilterOpGte:
		return ok && comparePayloadValues(actual, c.Value) >= 0
	case FilterOpLt:
		return ok && comparePayloadValues(actual, c.Value) < 0
	case FilterOpLte:
		return ok && comparePayloadValues(actual, c.Value) <= 0
	case FilterOpIn:
		return ok && slices.Contains(c.Values, actual)
	case FilterOpContains:
		return ok && strings.Contains(strings.ToLower(actual), strings.ToLower(c.Value))
	case FilterOpPrefix:
		return ok && strings.HasPrefix(actual, c.Value)
	default:
		return false
	}
}

func matchFilterClauses(payload map[string]string, clauses []FilterClause) bool {
	for _, c := range clauses {
		if !matchFilterClause(payload, c) {
			return false
		}
	}
	return true
}

func matchesAllFilters(r Record, eqFilter map[string]string, clauses []FilterClause) bool {
	if !matches(r, eqFilter) {
		return false
	}
	if len(clauses) == 0 {
		return true
	}
	return matchFilterClauses(r.Payload, clauses)
}

func validateHybridParams(q Search) error {
	if q.HybridAlpha < 0 || q.HybridAlpha > 1 || math.IsNaN(q.HybridAlpha) {
		return errors.New("hybrid_alpha must be between 0 and 1")
	}
	if q.RRFK < 0 || q.RRFK > 10000 {
		return errors.New("rrf_k must be between 0 and 10000")
	}
	return nil
}
