package adapter

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"time"
)

// Elasticsearch reads canary records over the REST API.
//
// No official client dependency: the project ships three dependencies and a
// search client would be a fourth for what amounts to posting JSON. The
// queries here are plain _search and _count calls.
//
// The hard part of this adapter is counting distinct sequences exactly.
// Elasticsearch's cardinality aggregation is approximate above
// precision_threshold, and docs/adapters.md forbids an approximate distinct
// count for a specific reason: it makes a complete range occasionally look
// short, and the verifier then reports a gap that does not exist. That is the
// worst failure this project can have, because it libels a working pipeline.
//
// The fix is to exploit the fact that sequences partition cleanly. Distinct
// counts over disjoint sequence windows sum exactly, so a wide range is split
// into windows no larger than the precision threshold, each of which
// Elasticsearch counts exactly, and the results are added. Bounded round
// trips, exact answer, no approximation anywhere.
type Elasticsearch struct {
	name     string
	addr     string
	index    string
	user     string
	password string
	settle   time.Duration
	client   *http.Client
}

type ElasticsearchConfig struct {
	// Addr is the base URL, for example http://localhost:9200.
	Addr string
	// Index is the index or alias holding canary records.
	Index string
	// Name labels this sink in reports. Defaults to "elasticsearch".
	Name string

	User     string
	Password string

	// Settle is the store's own consistency floor. Elasticsearch makes a
	// document searchable on the next refresh, one second by default, and a
	// bulk indexer adds its own flush interval on top. Default is deliberately
	// generous: reporting a shorter delay than the store needs is how a
	// harness accuses a store of losing a document it had not finished
	// indexing.
	Settle  time.Duration
	Timeout time.Duration
}

const (
	defaultESSettle  = 10 * time.Second
	defaultESTimeout = 30 * time.Second

	// esMaxExactCardinality is the largest precision_threshold Elasticsearch
	// honours. At or below this many distinct values the cardinality
	// aggregation is exact, which is the only reason it is usable here.
	esMaxExactCardinality = 40000

	// esPageSize bounds composite aggregation pages on the detail path.
	esPageSize = 1000
)

func NewElasticsearch(cfg ElasticsearchConfig) (*Elasticsearch, error) {
	if cfg.Addr == "" {
		return nil, fmt.Errorf("elasticsearch: Addr is required")
	}
	if cfg.Index == "" {
		return nil, fmt.Errorf("elasticsearch: Index is required")
	}
	// The index name is interpolated into the request path, so it is validated
	// rather than trusted. Elasticsearch index names are far more permissive
	// than this, but a canary index does not need the exotic characters and a
	// path separator here would address a different endpoint entirely.
	if strings.ContainsAny(cfg.Index, "/?#% \t\n") {
		return nil, fmt.Errorf("elasticsearch: index %q contains a character that is not safe in a request path", cfg.Index)
	}

	name := cfg.Name
	if name == "" {
		name = "elasticsearch"
	}
	settle := cfg.Settle
	if settle <= 0 {
		settle = defaultESSettle
	}
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = defaultESTimeout
	}

	return &Elasticsearch{
		name:     name,
		addr:     strings.TrimRight(cfg.Addr, "/"),
		index:    cfg.Index,
		user:     cfg.User,
		password: cfg.Password,
		settle:   settle,
		client:   &http.Client{Timeout: timeout},
	}, nil
}

func (e *Elasticsearch) Name() string              { return e.name }
func (e *Elasticsearch) SettleHint() time.Duration { return e.settle }
func (e *Elasticsearch) Close() error              { e.client.CloseIdleConnections(); return nil }

// post sends a JSON body and decodes the response into out.
func (e *Elasticsearch) post(ctx context.Context, path string, body, out any) error {
	buf, err := json.Marshal(body)
	if err != nil {
		return fmt.Errorf("elasticsearch: encoding request: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, e.addr+path, bytes.NewReader(buf))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if e.user != "" {
		req.SetBasicAuth(e.user, e.password)
	}

	resp, err := e.client.Do(req)
	if err != nil {
		return fmt.Errorf("elasticsearch: %s: %w", path, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		// Bounded read. An Elasticsearch error body can carry the whole failed
		// query back, and that is not worth putting in an error string.
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		msg := strings.TrimSpace(string(raw))
		if len(msg) > 400 {
			msg = msg[:400]
		}
		return fmt.Errorf("elasticsearch: %s returned %d: %s", path, resp.StatusCode, msg)
	}
	if out == nil {
		return nil
	}
	if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
		return fmt.Errorf("elasticsearch: decoding response: %w", err)
	}
	return nil
}

// streamFilter is the term and range filter every query shares. Values travel
// as query DSL values, never as concatenated query string text, so a source
// identifier carried by the pipeline cannot alter the query's shape.
func streamFilter(src, epoch, kind string, from, to uint64) []any {
	return []any{
		map[string]any{"term": map[string]any{"src": src}},
		map[string]any{"term": map[string]any{"ep": epoch}},
		map[string]any{"term": map[string]any{"kind": kind}},
		map[string]any{"range": map[string]any{"seq": map[string]any{"gte": from, "lte": to}}},
	}
}

// CountRange returns exact distinct and total counts over [from, to].
func (e *Elasticsearch) CountRange(ctx context.Context, src, epoch string, from, to uint64) (uint64, uint64, error) {
	if from > to {
		return 0, 0, nil
	}

	var distinct, total uint64
	// Windowed so each cardinality aggregation stays inside the exact regime.
	// Windows are disjoint in seq, so their distinct counts add up exactly.
	for lo := from; lo <= to; {
		hi := lo + esMaxExactCardinality - 1
		if hi > to || hi < lo { // hi < lo guards the uint64 wrap at the top end
			hi = to
		}

		var res struct {
			Hits struct {
				Total struct{ Value uint64 } `json:"total"`
			} `json:"hits"`
			Aggregations struct {
				Distinct struct{ Value uint64 } `json:"distinct_seq"`
			} `json:"aggregations"`
		}
		body := map[string]any{
			"size":             0,
			"track_total_hits": true,
			"query": map[string]any{
				"bool": map[string]any{"filter": streamFilter(src, epoch, "canary", lo, hi)},
			},
			"aggs": map[string]any{
				"distinct_seq": map[string]any{
					"cardinality": map[string]any{
						"field":               "seq",
						"precision_threshold": esMaxExactCardinality,
					},
				},
			},
		}
		if err := e.post(ctx, "/"+e.index+"/_search", body, &res); err != nil {
			return 0, 0, err
		}

		distinct += res.Aggregations.Distinct.Value
		total += res.Hits.Total.Value

		if hi == to {
			break
		}
		lo = hi + 1
	}

	if distinct > total {
		// Impossible, and worth refusing rather than returning. It would mean
		// the aggregation and the hit count disagree, and a verdict built on
		// that is not trustworthy in either direction.
		return 0, 0, fmt.Errorf("elasticsearch: distinct %d exceeds total %d over %d-%d, which is impossible",
			distinct, total, from, to)
	}
	return distinct, total, nil
}

// esBucket is one composite aggregation bucket keyed by sequence.
type esBucket struct {
	Key      struct{ Seq json.Number } `json:"key"`
	DocCount int                       `json:"doc_count"`
	Ingest   struct {
		Value float64 `json:"value"`
	} `json:"max_ingest"`
	ContTotal struct {
		Value float64 `json:"value"`
	} `json:"max_cont_total"`
}

// composite pages a composite aggregation over seq, calling fn per bucket.
//
// Composite is used rather than terms because it paginates deterministically
// and returns buckets in ascending key order, which is exactly the ordering
// FetchRange has to guarantee.
func (e *Elasticsearch) composite(ctx context.Context, src, epoch, kind string, from, to uint64, extraAggs map[string]any, fn func(esBucket) error) error {
	var after map[string]any
	for {
		sources := []any{
			map[string]any{"seq": map[string]any{"terms": map[string]any{"field": "seq", "order": "asc"}}},
		}
		comp := map[string]any{"size": esPageSize, "sources": sources}
		if after != nil {
			comp["after"] = after
		}
		aggs := map[string]any{"by_seq": map[string]any{"composite": comp, "aggs": extraAggs}}

		body := map[string]any{
			"size": 0,
			"query": map[string]any{
				"bool": map[string]any{"filter": streamFilter(src, epoch, kind, from, to)},
			},
			"aggs": aggs,
		}

		var res struct {
			Aggregations struct {
				BySeq struct {
					AfterKey map[string]any `json:"after_key"`
					Buckets  []esBucket     `json:"buckets"`
				} `json:"by_seq"`
			} `json:"aggregations"`
		}
		if err := e.post(ctx, "/"+e.index+"/_search", body, &res); err != nil {
			return err
		}

		for _, b := range res.Aggregations.BySeq.Buckets {
			if err := fn(b); err != nil {
				return err
			}
		}
		if len(res.Aggregations.BySeq.Buckets) < esPageSize || res.Aggregations.BySeq.AfterKey == nil {
			return nil
		}
		after = res.Aggregations.BySeq.AfterKey
	}
}

// FetchRange streams per-sequence detail in ascending sequence order.
func (e *Elasticsearch) FetchRange(ctx context.Context, src, epoch string, from, to uint64) (SeqIter, error) {
	partial, err := e.partialSet(ctx, src, epoch, from, to)
	if err != nil {
		return nil, err
	}

	var entries []Entry
	aggs := map[string]any{
		"max_ingest": map[string]any{"max": map[string]any{"field": "ingest_ts"}},
	}
	err = e.composite(ctx, src, epoch, "canary", from, to, aggs, func(b esBucket) error {
		seq, perr := b.Key.Seq.Int64()
		if perr != nil {
			return fmt.Errorf("elasticsearch: bucket key %q is not a sequence: %w", b.Key.Seq, perr)
		}
		ent := Entry{
			Seq:      uint64(seq),
			DupCount: b.DocCount,
			Partial:  partial[uint64(seq)],
		}
		// max on a date field comes back as epoch milliseconds.
		if b.Ingest.Value > 0 {
			ent.IngestTS = time.UnixMilli(int64(b.Ingest.Value)).UTC()
		}
		entries = append(entries, ent)
		return nil
	})
	if err != nil {
		return nil, err
	}

	return &fileIter{entries: entries}, nil
}

// partialSet finds multi-line events whose continuation lines did not all
// arrive: the bucket holds fewer continuation documents than the of= count
// the emitter declared.
func (e *Elasticsearch) partialSet(ctx context.Context, src, epoch string, from, to uint64) (map[uint64]bool, error) {
	out := map[uint64]bool{}
	aggs := map[string]any{
		"max_cont_total": map[string]any{"max": map[string]any{"field": "cont_total"}},
	}
	err := e.composite(ctx, src, epoch, "continuation", from, to, aggs, func(b esBucket) error {
		want := int(b.ContTotal.Value)
		if want > 0 && b.DocCount < want {
			seq, perr := b.Key.Seq.Int64()
			if perr != nil {
				return nil
			}
			out[uint64(seq)] = true
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// PartialSeqs implements PartialReporter.
func (e *Elasticsearch) PartialSeqs(ctx context.Context, src, epoch string, from, to uint64) ([]uint64, error) {
	set, err := e.partialSet(ctx, src, epoch, from, to)
	if err != nil {
		return nil, err
	}
	out := make([]uint64, 0, len(set))
	for seq := range set {
		out = append(out, seq)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out, nil
}

// EpochState reports whether the epoch closed cleanly and where it ended.
func (e *Elasticsearch) EpochState(ctx context.Context, src, epoch string) (EpochState, error) {
	var res struct {
		Aggregations struct {
			MaxSeq struct{ Value float64 } `json:"max_seq"`
			// The tag is required. Go's field matching is case-insensitive but
			// does not bridge the underscore, so an untagged DocCount silently
			// stays zero against Elasticsearch's doc_count and every epoch
			// looks like a crash rather than a clean shutdown.
			Finals struct {
				DocCount int `json:"doc_count"`
			} `json:"finals"`
			FinalSeq struct {
				Max struct{ Value float64 } `json:"max_final"`
			} `json:"final_scope"`
		} `json:"aggregations"`
	}
	body := map[string]any{
		"size": 0,
		"query": map[string]any{
			"bool": map[string]any{"filter": []any{
				map[string]any{"term": map[string]any{"src": src}},
				map[string]any{"term": map[string]any{"ep": epoch}},
			}},
		},
		"aggs": map[string]any{
			"max_seq": map[string]any{
				"max": map[string]any{"field": "seq"},
			},
			"finals": map[string]any{
				"filter": map[string]any{"term": map[string]any{"kind": "final"}},
			},
			"final_scope": map[string]any{
				"filter": map[string]any{"term": map[string]any{"kind": "final"}},
				"aggs": map[string]any{
					"max_final": map[string]any{"max": map[string]any{"field": "final_seq"}},
				},
			},
		},
	}
	if err := e.post(ctx, "/"+e.index+"/_search", body, &res); err != nil {
		return EpochState{}, err
	}

	st := EpochState{
		MaxSeq:   uint64(res.Aggregations.MaxSeq.Value),
		HasFinal: res.Aggregations.Finals.DocCount > 0,
		FinalSeq: uint64(res.Aggregations.FinalSeq.Max.Value),
	}
	return st, nil
}

// Doctor verifies the canary fields are queryable, not merely that the server
// answers. An index that responds but cannot see these fields reports every
// sequence as absent, which is a total-loss verdict against a healthy
// pipeline.
func (e *Elasticsearch) Doctor(ctx context.Context) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, e.addr+"/"+e.index+"/_mapping", nil)
	if err != nil {
		return err
	}
	if e.user != "" {
		req.SetBasicAuth(e.user, e.password)
	}
	resp, err := e.client.Do(req)
	if err != nil {
		return fmt.Errorf("elasticsearch: cannot reach %s: %w", e.addr, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return fmt.Errorf("elasticsearch: index %q does not exist", e.index)
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("elasticsearch: _mapping on %q returned %d", e.index, resp.StatusCode)
	}

	// Every field the adapter reads is exercised against a filter that cannot
	// match, so a missing or wrongly typed field fails here rather than
	// silently producing an empty result during a real verification.
	for _, probe := range []struct {
		field string
		body  map[string]any
	}{
		{"src", map[string]any{"term": map[string]any{"src": "__lossledger_doctor__"}}},
		{"ep", map[string]any{"term": map[string]any{"ep": "__lossledger_doctor__"}}},
		{"kind", map[string]any{"term": map[string]any{"kind": "__lossledger_doctor__"}}},
		{"seq", map[string]any{"range": map[string]any{"seq": map[string]any{"gte": 0, "lte": 0}}}},
		{"ingest_ts", map[string]any{"range": map[string]any{"ingest_ts": map[string]any{"gte": 0, "lte": 0}}}},
		{"cont_total", map[string]any{"range": map[string]any{"cont_total": map[string]any{"gte": 0, "lte": 0}}}},
		{"final_seq", map[string]any{"range": map[string]any{"final_seq": map[string]any{"gte": 0, "lte": 0}}}},
	} {
		body := map[string]any{"size": 0, "query": map[string]any{"bool": map[string]any{"filter": []any{probe.body}}}}
		if err := e.post(ctx, "/"+e.index+"/_search", body, nil); err != nil {
			return fmt.Errorf("elasticsearch: field %q is not queryable: %w", probe.field, err)
		}
	}
	return nil
}

// Mapping returns the index mapping this adapter expects, so the shipped
// mapping and the queries cannot drift apart.
func (e *Elasticsearch) Mapping() string {
	return `{
  "mappings": {
    "properties": {
      "src":        { "type": "keyword" },
      "ep":         { "type": "keyword" },
      "seq":        { "type": "long" },
      "ts":         { "type": "date_nanos" },
      "shape":      { "type": "keyword" },
      "kind":       { "type": "keyword" },
      "cont_index": { "type": "integer" },
      "cont_total": { "type": "integer" },
      "final_seq":  { "type": "long" },
      "ingest_ts":  { "type": "date" }
    }
  }
}`
}
