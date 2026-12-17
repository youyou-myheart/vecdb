package vector

import (
	"math"
	"sort"
	"strings"
	"unicode"
)

const (
	bm25K1          = 1.2
	bm25B           = 0.75
	defaultRRFK     = 60
	defaultHybridAl = 0.5
)

type bm25Doc struct {
	totalLen int
	allTF    map[string]int
	fieldTF  map[string]map[string]int
	fieldLen map[string]int
}

// bm25Index is an in-memory inverted lexical index maintained alongside
// HNSWIndex postings under the index mutex.
type bm25Index struct {
	docs        map[string]bm25Doc
	postings    map[string]map[string]struct{} // term -> docID set
	totalDocLen int
}

func newBM25Index() *bm25Index {
	return &bm25Index{
		docs:     make(map[string]bm25Doc),
		postings: make(map[string]map[string]struct{}),
	}
}

func tokenizeText(s string) []string {
	if s == "" {
		return nil
	}
	var tokens []string
	var buf strings.Builder
	flush := func() {
		if buf.Len() > 0 {
			tokens = append(tokens, buf.String())
			buf.Reset()
		}
	}
	for _, r := range s {
		if unicode.Is(unicode.Han, r) || unicode.Is(unicode.Hiragana, r) || unicode.Is(unicode.Katakana, r) || unicode.Is(unicode.Hangul, r) {
			flush()
			tokens = append(tokens, string(unicode.ToLower(r)))
			continue
		}
		if unicode.IsLetter(r) || unicode.IsDigit(r) {
			buf.WriteRune(unicode.ToLower(r))
		} else {
			flush()
		}
	}
	flush()
	return tokens
}

func (b *bm25Index) add(r Record) {
	if b == nil {
		return
	}
	b.remove(r.ID)
	if r.Deleted || len(r.Payload) == 0 {
		return
	}
	doc := bm25Doc{
		allTF:    make(map[string]int),
		fieldTF:  make(map[string]map[string]int, len(r.Payload)),
		fieldLen: make(map[string]int, len(r.Payload)),
	}
	for field, val := range r.Payload {
		toks := tokenizeText(val)
		if len(toks) == 0 {
			continue
		}
		ftf := make(map[string]int, len(toks))
		for _, tok := range toks {
			ftf[tok]++
			doc.allTF[tok]++
			doc.totalLen++
		}
		doc.fieldTF[field] = ftf
		doc.fieldLen[field] = len(toks)
	}
	if doc.totalLen == 0 {
		return
	}
	b.docs[r.ID] = doc
	b.totalDocLen += doc.totalLen
	for term := range doc.allTF {
		set := b.postings[term]
		if set == nil {
			set = make(map[string]struct{})
			b.postings[term] = set
		}
		set[r.ID] = struct{}{}
	}
}

func (b *bm25Index) remove(id string) {
	if b == nil {
		return
	}
	doc, ok := b.docs[id]
	if !ok {
		return
	}
	b.totalDocLen -= doc.totalLen
	if b.totalDocLen < 0 {
		b.totalDocLen = 0
	}
	for term := range doc.allTF {
		if set, ok := b.postings[term]; ok {
			delete(set, id)
			if len(set) == 0 {
				delete(b.postings, term)
			}
		}
	}
	delete(b.docs, id)
}

type bm25Hit struct {
	id    string
	score float64
}

func (b *bm25Index) search(queryText string, fields []string, allowed map[string]struct{}, k int) []bm25Hit {
	if b == nil || k <= 0 || len(b.docs) == 0 {
		return nil
	}
	rawTerms := tokenizeText(queryText)
	if len(rawTerms) == 0 {
		return nil
	}
	// Deduplicate query terms while preserving query term weight if repeated.
	qtf := make(map[string]int, len(rawTerms))
	for _, t := range rawTerms {
		qtf[t]++
	}
	candidates := make(map[string]struct{})
	for term := range qtf {
		for docID := range b.postings[term] {
			if allowed != nil {
				if _, ok := allowed[docID]; !ok {
					continue
				}
			}
			candidates[docID] = struct{}{}
		}
	}
	if len(candidates) == 0 {
		return nil
	}
	nDocs := float64(len(b.docs))
	avgDL := float64(b.totalDocLen) / nDocs
	if avgDL <= 0 {
		avgDL = 1.0
	}
	fieldFilter := len(fields) > 0
	hits := make([]bm25Hit, 0, len(candidates))
	for docID := range candidates {
		doc, ok := b.docs[docID]
		if !ok {
			continue
		}
		docLen := float64(doc.totalLen)
		if fieldFilter {
			fl := 0
			for _, f := range fields {
				fl += doc.fieldLen[f]
			}
			if fl == 0 {
				continue
			}
			docLen = float64(fl)
		}
		var score float64
		for term, qWeight := range qtf {
			tf := 0
			if fieldFilter {
				for _, f := range fields {
					if m := doc.fieldTF[f]; m != nil {
						tf += m[term]
					}
				}
			} else {
				tf = doc.allTF[term]
			}
			if tf == 0 {
				continue
			}
			df := float64(len(b.postings[term]))
			idf := math.Log(1.0 + (nDocs-df+0.5)/(df+0.5))
			tfF := float64(tf)
			denom := tfF + bm25K1*(1.0-bm25B+bm25B*(docLen/avgDL))
			score += float64(qWeight) * idf * (tfF * (bm25K1 + 1.0)) / denom
		}
		if score > 0 {
			hits = append(hits, bm25Hit{id: docID, score: score})
		}
	}
	sort.Slice(hits, func(i, j int) bool {
		if hits[i].score == hits[j].score {
			return hits[i].id < hits[j].id
		}
		return hits[i].score > hits[j].score
	})
	if len(hits) > k {
		hits = hits[:k]
	}
	return hits
}

// fuseHybridRRF combines ranked dense vector hits and ranked BM25 lexical hits
// using weighted Reciprocal Rank Fusion and maps the fused score onto a
// monotonically decreasing distance in (0, 1] so single-partition and
// multi-partition search merges remain consistent.
func fuseHybridRRF(dense []Hit, lexical []bm25Hit, records map[string]Record, alpha float64, rrfK int, k int) []Hit {
	if rrfK <= 0 {
		rrfK = defaultRRFK
	}
	if alpha <= 0 && len(dense) > 0 && len(lexical) > 0 {
		alpha = defaultHybridAl
	}
	scores := make(map[string]float64, len(dense)+len(lexical))
	for rank, h := range dense {
		scores[h.ID] += alpha / float64(rrfK+rank+1)
	}
	beta := 1.0 - alpha
	for rank, h := range lexical {
		scores[h.id] += beta / float64(rrfK+rank+1)
	}
	fused := make([]candidate, 0, len(scores))
	for id, s := range scores {
		r, ok := records[id]
		if !ok || r.Deleted {
			continue
		}
		dist := 1.0 / (1.0 + s*float64(rrfK))
		fused = append(fused, candidate{id: id, revision: r.Revision, distance: dist})
	}
	sort.Slice(fused, func(a, b int) bool { return better(fused[a], fused[b]) })
	if len(fused) > k {
		fused = fused[:k]
	}
	out := make([]Hit, len(fused))
	for j, c := range fused {
		out[j] = Hit{
			ID:       c.id,
			Revision: c.revision,
			Distance: c.distance,
			Payload:  clonePayload(records[c.id].Payload),
		}
	}
	return out
}
