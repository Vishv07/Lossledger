package adapter

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"
)

// fakeES implements enough of the Elasticsearch search API to answer this
// adapter's queries with the same semantics a real cluster would: inclusive
// range bounds, an exact cardinality below precision_threshold, composite
// buckets returned in ascending key order with doc_count per bucket, and
// filter aggregations for epoch termination.
//
// What this proves: the adapter builds valid query DSL, pages composite
// aggregations correctly, parses the response shapes, and satisfies the
// shared conformance suite.
//
// What it does not prove: that a real Elasticsearch answers identically. The
// double was written from the same understanding as the adapter and would
// share any misunderstanding, which is why the integration test exists
// separately and this package claims nothing about a real cluster.
type fakeES struct {
	mu   sync.Mutex
	rows []esRow

	failWith int
	// searches counts requests, so a test can assert the windowing actually
	// issued more than one round trip rather than assuming it did.
	searches int
	// noMapping makes _mapping 404, standing in for a missing index.
	noMapping bool
}

type esRow struct {
	src, ep   string
	seq       uint64
	kind      string
	contTotal int
	finalSeq  uint64
	ingestMS  int64
}

func newFakeES(t *testing.T) (*fakeES, *Elasticsearch) {
	t.Helper()
	f := &fakeES{}
	srv := httptest.NewServer(f)
	t.Cleanup(srv.Close)

	sink, err := NewElasticsearch(ElasticsearchConfig{
		Addr:   srv.URL,
		Index:  "lossledger-canary",
		Settle: time.Second,
	})
	if err != nil {
		t.Fatalf("NewElasticsearch: %v", err)
	}
	return f, sink
}

func (f *fakeES) insert(src, ep string, seqs []uint64, dups map[uint64]int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, seq := range seqs {
		n := 1
		if d, ok := dups[seq]; ok {
			n = d
		}
		for i := 0; i < n; i++ {
			f.rows = append(f.rows, esRow{
				src: src, ep: ep, seq: seq, kind: "canary",
				ingestMS: 1_700_000_000_000 + int64(seq),
			})
		}
	}
}

// filterSpec is what the adapter asked for, pulled back out of the query DSL.
type filterSpec struct {
	src, ep, kind string
	from, to      uint64
	hasRange      bool
}

func parseFilters(q map[string]any) filterSpec {
	var spec filterSpec
	spec.to = ^uint64(0)
	b, _ := q["bool"].(map[string]any)
	if b == nil {
		return spec
	}
	list, _ := b["filter"].([]any)
	for _, raw := range list {
		clause, _ := raw.(map[string]any)
		if term, ok := clause["term"].(map[string]any); ok {
			for k, v := range term {
				s, _ := v.(string)
				switch k {
				case "src":
					spec.src = s
				case "ep":
					spec.ep = s
				case "kind":
					spec.kind = s
				}
			}
		}
		if rng, ok := clause["range"].(map[string]any); ok {
			if seq, ok := rng["seq"].(map[string]any); ok {
				spec.hasRange = true
				if g, ok := seq["gte"].(float64); ok {
					spec.from = uint64(g)
				}
				if l, ok := seq["lte"].(float64); ok {
					spec.to = uint64(l)
				}
			}
		}
	}
	return spec
}

func (f *fakeES) matching(spec filterSpec) []esRow {
	var out []esRow
	for _, r := range f.rows {
		if spec.src != "" && r.src != spec.src {
			continue
		}
		if spec.ep != "" && r.ep != spec.ep {
			continue
		}
		if spec.kind != "" && r.kind != spec.kind {
			continue
		}
		// Inclusive at both ends, which is what the Sink contract requires.
		if spec.hasRange && (r.seq < spec.from || r.seq > spec.to) {
			continue
		}
		out = append(out, r)
	}
	return out
}

func (f *fakeES) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	if f.failWith != 0 {
		code := f.failWith
		f.failWith = 0
		f.mu.Unlock()
		w.WriteHeader(code)
		_, _ = w.Write([]byte(`{"error":{"reason":"injected"}}`))
		return
	}
	noMapping := f.noMapping
	f.mu.Unlock()

	if strings.HasSuffix(r.URL.Path, "/_mapping") {
		if noMapping {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"lossledger-canary":{"mappings":{}}}`))
		return
	}

	if !strings.HasSuffix(r.URL.Path, "/_search") {
		w.WriteHeader(http.StatusNotFound)
		return
	}

	var body map[string]any
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	f.mu.Lock()
	f.searches++
	q, _ := body["query"].(map[string]any)
	spec := parseFilters(q)
	rows := f.matching(spec)
	aggs, _ := body["aggs"].(map[string]any)
	f.mu.Unlock()

	switch {
	case aggs == nil:
		// A doctor probe: no aggregations, just a filter that cannot match.
		f.writeJSON(w, map[string]any{
			"hits": map[string]any{"total": map[string]any{"value": len(rows)}},
		})

	case aggs["distinct_seq"] != nil:
		seen := map[uint64]bool{}
		for _, r := range rows {
			seen[r.seq] = true
		}
		f.writeJSON(w, map[string]any{
			"hits":         map[string]any{"total": map[string]any{"value": len(rows)}},
			"aggregations": map[string]any{"distinct_seq": map[string]any{"value": len(seen)}},
		})

	case aggs["by_seq"] != nil:
		f.writeComposite(w, aggs, rows)

	case aggs["max_seq"] != nil:
		f.writeEpochState(w, rows)

	default:
		f.writeJSON(w, map[string]any{"hits": map[string]any{"total": map[string]any{"value": 0}}})
	}
}

func (f *fakeES) writeComposite(w http.ResponseWriter, aggs map[string]any, rows []esRow) {
	bySeq, _ := aggs["by_seq"].(map[string]any)
	comp, _ := bySeq["composite"].(map[string]any)
	size := esPageSize
	if s, ok := comp["size"].(float64); ok {
		size = int(s)
	}
	var afterSeq uint64
	hasAfter := false
	if after, ok := comp["after"].(map[string]any); ok {
		switch v := after["seq"].(type) {
		case float64:
			afterSeq, hasAfter = uint64(v), true
		case string:
			var parsed uint64
			if _, err := fmt.Sscanf(v, "%d", &parsed); err == nil {
				afterSeq, hasAfter = parsed, true
			}
		}
	}

	grouped := map[uint64][]esRow{}
	for _, r := range rows {
		grouped[r.seq] = append(grouped[r.seq], r)
	}
	keys := make([]uint64, 0, len(grouped))
	for k := range grouped {
		if hasAfter && k <= afterSeq {
			continue
		}
		keys = append(keys, k)
	}
	// Ascending, which is the ordering the adapter relies on.
	sort.Slice(keys, func(i, j int) bool { return keys[i] < keys[j] })
	if len(keys) > size {
		keys = keys[:size]
	}

	inner, _ := bySeq["aggs"].(map[string]any)
	buckets := make([]map[string]any, 0, len(keys))
	for _, k := range keys {
		group := grouped[k]
		b := map[string]any{"key": map[string]any{"seq": k}, "doc_count": len(group)}
		if inner["max_ingest"] != nil {
			var max int64
			for _, r := range group {
				if r.ingestMS > max {
					max = r.ingestMS
				}
			}
			b["max_ingest"] = map[string]any{"value": max}
		}
		if inner["max_cont_total"] != nil {
			var max int
			for _, r := range group {
				if r.contTotal > max {
					max = r.contTotal
				}
			}
			b["max_cont_total"] = map[string]any{"value": max}
		}
		buckets = append(buckets, b)
	}

	out := map[string]any{"buckets": buckets}
	if len(buckets) == size && len(buckets) > 0 {
		out["after_key"] = map[string]any{"seq": keys[len(keys)-1]}
	}
	f.writeJSON(w, map[string]any{"aggregations": map[string]any{"by_seq": out}})
}

func (f *fakeES) writeEpochState(w http.ResponseWriter, rows []esRow) {
	var maxSeq, maxFinal uint64
	finals := 0
	for _, r := range rows {
		if r.seq > maxSeq {
			maxSeq = r.seq
		}
		if r.kind == "final" {
			finals++
			if r.finalSeq > maxFinal {
				maxFinal = r.finalSeq
			}
		}
	}
	f.writeJSON(w, map[string]any{
		"hits": map[string]any{"total": map[string]any{"value": len(rows)}},
		"aggregations": map[string]any{
			"max_seq":     map[string]any{"value": maxSeq},
			"finals":      map[string]any{"doc_count": finals},
			"final_scope": map[string]any{"max_final": map[string]any{"value": maxFinal}},
		},
	})
}

func (f *fakeES) writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}

// TestElasticsearchConformance runs the shared specification. This is the test
// that matters: it is the same suite every other adapter is held to.
func TestElasticsearchConformance(t *testing.T) {
	f, sink := newFakeES(t)
	Conformance{
		Sink: sink,
		Seed: func(ctx context.Context, src, epoch string, seqs []uint64, dups map[uint64]int) error {
			f.insert(src, epoch, seqs, dups)
			return nil
		},
	}.Run(t)
}

func TestElasticsearchRejectsBadConfig(t *testing.T) {
	for _, tc := range []struct {
		name string
		cfg  ElasticsearchConfig
	}{
		{"no addr", ElasticsearchConfig{Index: "i"}},
		{"no index", ElasticsearchConfig{Addr: "http://x"}},
		{"index with a path separator", ElasticsearchConfig{Addr: "http://x", Index: "a/_all"}},
		{"index with a query marker", ElasticsearchConfig{Addr: "http://x", Index: "a?b"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := NewElasticsearch(tc.cfg); err == nil {
				t.Fatal("expected an error")
			}
		})
	}
}

// TestElasticsearchCountIsExactAcrossWindows is the point of the windowing.
//
// A single cardinality aggregation is only exact at or below
// precision_threshold. The adapter splits wider ranges into disjoint windows
// and sums them, which is exact because a sequence belongs to exactly one
// window. This checks the arithmetic and that the split really happened.
func TestElasticsearchCountIsExactAcrossWindows(t *testing.T) {
	f, sink := newFakeES(t)

	// Sequences on either side of a window boundary, plus one far past it.
	seqs := []uint64{1, 2, esMaxExactCardinality - 1, esMaxExactCardinality,
		esMaxExactCardinality + 1, esMaxExactCardinality * 2, esMaxExactCardinality*2 + 5}
	f.insert("s", "e", seqs, nil)

	before := f.searches
	distinct, total, err := sink.CountRange(context.Background(), "s", "e", 1, esMaxExactCardinality*3)
	if err != nil {
		t.Fatal(err)
	}
	if distinct != uint64(len(seqs)) {
		t.Errorf("distinct = %d, want %d", distinct, len(seqs))
	}
	if total != uint64(len(seqs)) {
		t.Errorf("total = %d, want %d", total, len(seqs))
	}
	if got := f.searches - before; got < 3 {
		t.Errorf("issued %d searches for a 3-window range, want at least 3: the range was not split", got)
	}
}

// TestElasticsearchCountRangeInclusive guards the bound that bisection
// depends on. An exclusive upper bound loses one sequence per range and
// bisection multiplies that into phantom gaps at every level.
func TestElasticsearchCountRangeInclusive(t *testing.T) {
	f, sink := newFakeES(t)
	f.insert("s", "e", []uint64{10, 11, 12}, nil)

	distinct, _, err := sink.CountRange(context.Background(), "s", "e", 10, 12)
	if err != nil {
		t.Fatal(err)
	}
	if distinct != 3 {
		t.Errorf("CountRange(10,12) = %d, want 3: bounds are not inclusive at both ends", distinct)
	}

	lo, _, _ := sink.CountRange(context.Background(), "s", "e", 10, 11)
	hi, _, _ := sink.CountRange(context.Background(), "s", "e", 12, 12)
	if lo+hi != distinct {
		t.Errorf("halves %d + %d do not sum to the whole %d", lo, hi, distinct)
	}
}

// TestElasticsearchFetchRangePagesInOrder checks the composite paging,
// because FetchRange has to return ascending sequences across page
// boundaries, not just within one page.
func TestElasticsearchFetchRangePagesInOrder(t *testing.T) {
	f, sink := newFakeES(t)
	n := uint64(esPageSize*2 + 7)
	seqs := make([]uint64, 0, n)
	for i := uint64(1); i <= n; i++ {
		seqs = append(seqs, i)
	}
	f.insert("s", "e", seqs, map[uint64]int{5: 3})

	iter, err := sink.FetchRange(context.Background(), "s", "e", 1, n)
	if err != nil {
		t.Fatal(err)
	}
	defer iter.Close()

	var count, last uint64
	var dupSeen int
	for iter.Next() {
		ent := iter.Entry()
		if last != 0 && ent.Seq <= last {
			t.Fatalf("not ascending: %d after %d", ent.Seq, last)
		}
		last = ent.Seq
		count++
		if ent.Seq == 5 {
			dupSeen = ent.DupCount
		}
		if ent.IngestTS.IsZero() {
			t.Fatalf("sequence %d has no ingest timestamp, so latency and ordering would be blind", ent.Seq)
		}
	}
	if err := iter.Err(); err != nil {
		t.Fatal(err)
	}
	if count != n {
		t.Errorf("fetched %d entries across pages, want %d", count, n)
	}
	if dupSeen != 3 {
		t.Errorf("duplicate count for seq 5 = %d, want 3", dupSeen)
	}
}

// TestElasticsearchDoctorCatchesMissingIndex matters because an index that
// does not exist answers queries with zero hits, which the verifier would
// read as total loss against a healthy pipeline.
func TestElasticsearchDoctorCatchesMissingIndex(t *testing.T) {
	f, sink := newFakeES(t)
	f.mu.Lock()
	f.noMapping = true
	f.mu.Unlock()

	err := sink.Doctor(context.Background())
	if err == nil {
		t.Fatal("Doctor passed against a missing index, so every sequence would be reported absent")
	}
	if !strings.Contains(err.Error(), "does not exist") {
		t.Errorf("error should name the missing index, got: %v", err)
	}
}

func TestElasticsearchSurfacesServerErrors(t *testing.T) {
	f, sink := newFakeES(t)
	f.mu.Lock()
	f.failWith = http.StatusInternalServerError
	f.mu.Unlock()

	if _, _, err := sink.CountRange(context.Background(), "s", "e", 1, 10); err == nil {
		t.Fatal("a 500 from the server must not be reported as a clean zero count")
	}
}

func TestElasticsearchEpochState(t *testing.T) {
	f, sink := newFakeES(t)
	f.insert("s", "e", []uint64{1, 2, 3}, nil)
	f.mu.Lock()
	f.rows = append(f.rows, esRow{src: "s", ep: "e", kind: "final", finalSeq: 3})
	f.mu.Unlock()

	st, err := sink.EpochState(context.Background(), "s", "e")
	if err != nil {
		t.Fatal(err)
	}
	if !st.HasFinal {
		t.Error("HasFinal = false, want true: a clean shutdown would look like a crash")
	}
	if st.FinalSeq != 3 {
		t.Errorf("FinalSeq = %d, want 3", st.FinalSeq)
	}
	if st.MaxSeq != 3 {
		t.Errorf("MaxSeq = %d, want 3", st.MaxSeq)
	}
}
