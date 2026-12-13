package adapter

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"
)

// These tests run against a real Elasticsearch, which is the only thing that
// can settle whether the adapter's queries mean what the unit tests assume.
//
// The unit tests use a double that answers the same query DSL with the same
// semantics. That proves the adapter builds valid queries and parses the
// response shapes. It cannot prove Elasticsearch agrees, because the double
// was written from the same understanding as the adapter and would share any
// misunderstanding.
//
// Skipped unless LOSSLEDGER_ES_ADDR is set, so the ordinary suite and CI need
// no Docker:
//
//	export CANARY_DIR=/tmp/ll-canary && mkdir -p $CANARY_DIR
//	set -a && . testbed/versions.lock && set +a
//	docker compose -f testbed/vector-elasticsearch.compose.yaml up -d
//	LOSSLEDGER_ES_ADDR=http://127.0.0.1:19200 go test ./internal/adapter/ -run ESIntegration -v
const esAddrEnv = "LOSSLEDGER_ES_ADDR"

func liveES(t *testing.T) (*Elasticsearch, string) {
	t.Helper()
	addr := os.Getenv(esAddrEnv)
	if addr == "" {
		t.Skipf("set %s to run against a real Elasticsearch", esAddrEnv)
	}

	sink, err := NewElasticsearch(ElasticsearchConfig{
		Addr:    addr,
		Index:   envOr("LOSSLEDGER_ES_INDEX", "lossledger-canary"),
		Settle:  3 * time.Second,
		Timeout: 30 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := sink.Doctor(context.Background()); err != nil {
		t.Fatalf("the cluster at %s is not usable: %v", addr, err)
	}
	return sink, addr
}

// esBulkIndex writes documents directly, standing in for the pipeline. The
// suite never writes through the adapter, which has no write method by design.
func esBulkIndex(t *testing.T, addr, index string, docs []map[string]any) {
	t.Helper()
	if len(docs) == 0 {
		return
	}

	var body bytes.Buffer
	for _, d := range docs {
		meta := map[string]any{"index": map[string]any{"_index": index}}
		m, _ := json.Marshal(meta)
		body.Write(m)
		body.WriteByte('\n')
		line, _ := json.Marshal(d)
		body.Write(line)
		body.WriteByte('\n')
	}

	// refresh=wait_for makes the write searchable before the call returns,
	// which is what the conformance suite's "synchronous seed" contract needs.
	req, err := http.NewRequest(http.MethodPost, addr+"/_bulk?refresh=wait_for", &body)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/x-ndjson")

	resp, err := (&http.Client{Timeout: 60 * time.Second}).Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		buf := make([]byte, 2048)
		n, _ := resp.Body.Read(buf)
		t.Fatalf("_bulk returned %d: %s", resp.StatusCode, buf[:n])
	}

	// A 200 from _bulk does not mean every item succeeded. Checking the per
	// item errors matters here: a mapping conflict would otherwise look like
	// loss, and the harness would blame the pipeline for a rejected document.
	var out struct {
		Errors bool `json:"errors"`
		Items  []map[string]struct {
			Status int             `json:"status"`
			Error  json.RawMessage `json:"error"`
		} `json:"items"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatalf("decoding _bulk response: %v", err)
	}
	if out.Errors {
		for _, item := range out.Items {
			for _, v := range item {
				if len(v.Error) > 0 {
					t.Fatalf("_bulk rejected a document with status %d: %s", v.Status, v.Error)
				}
			}
		}
		t.Fatal("_bulk reported errors but no item carried one")
	}
}

// TestESIntegrationConformance runs the shared specification against a real
// cluster. This is the test that upgrades the adapter from "passes against a
// double" to "verified".
func TestESIntegrationConformance(t *testing.T) {
	sink, addr := liveES(t)
	index := envOr("LOSSLEDGER_ES_INDEX", "lossledger-canary")

	Conformance{
		Sink: sink,
		// Its own source per run, so the suite needs no clean index and will
		// not disturb data a scenario already produced.
		Src: fmt.Sprintf("conformance-%d", time.Now().UnixNano()),
		Seed: func(ctx context.Context, src, epoch string, seqs []uint64, dups map[uint64]int) error {
			var docs []map[string]any
			for _, seq := range seqs {
				n := 1
				if d, ok := dups[seq]; ok {
					n = d
				}
				for i := 0; i < n; i++ {
					docs = append(docs, map[string]any{
						"src": src, "ep": epoch, "seq": seq,
						"kind": "canary", "shape": "plain",
						"cont_index": 0, "cont_total": 0,
					})
				}
			}
			esBulkIndex(t, addr, index, docs)
			return nil
		},
	}.Run(t)
}

// TestESIntegrationAgainstPipelineData verifies the adapter against documents
// a real Vector produced, rather than documents the test wrote. The difference
// matters: Vector decides the field types and the timestamp encoding, and a
// mismatch there would be invisible to a test that indexes its own documents.
func TestESIntegrationAgainstPipelineData(t *testing.T) {
	sink, _ := liveES(t)
	ctx := context.Background()

	src := os.Getenv("LOSSLEDGER_ES_SRC")
	epoch := os.Getenv("LOSSLEDGER_ES_EPOCH")
	if src == "" || epoch == "" {
		t.Skip("set LOSSLEDGER_ES_SRC and LOSSLEDGER_ES_EPOCH to a run the pipeline produced")
	}

	state, err := sink.EpochState(ctx, src, epoch)
	if err != nil {
		t.Fatalf("EpochState: %v", err)
	}
	t.Logf("epoch state: hasFinal=%v finalSeq=%d maxSeq=%d", state.HasFinal, state.FinalSeq, state.MaxSeq)
	if state.MaxSeq == 0 {
		t.Fatal("the index holds no canary documents for this source and epoch")
	}

	upTo := state.MaxSeq
	if state.HasFinal && state.FinalSeq > upTo {
		upTo = state.FinalSeq
	}

	distinct, total, err := sink.CountRange(ctx, src, epoch, 1, upTo)
	if err != nil {
		t.Fatalf("CountRange: %v", err)
	}
	t.Logf("counted %d distinct and %d total over 1 to %d", distinct, total, upTo)
	if distinct > total {
		t.Errorf("distinct %d exceeds total %d, which is impossible", distinct, total)
	}

	// Bisection assumes a range split in two counts to the same total as the
	// whole. This is also where the windowed cardinality would show up if the
	// windows were not disjoint.
	mid := upTo / 2
	lo, _, err := sink.CountRange(ctx, src, epoch, 1, mid)
	if err != nil {
		t.Fatal(err)
	}
	hi, _, err := sink.CountRange(ctx, src, epoch, mid+1, upTo)
	if err != nil {
		t.Fatal(err)
	}
	if lo+hi != distinct {
		t.Errorf("halves count %d + %d = %d but the whole counts %d: the bounds are not inclusive the way bisection assumes",
			lo, hi, lo+hi, distinct)
	}

	iter, err := sink.FetchRange(ctx, src, epoch, 1, mid)
	if err != nil {
		t.Fatal(err)
	}
	defer iter.Close()

	var fetched, last uint64
	var withIngest int
	for iter.Next() {
		e := iter.Entry()
		if last != 0 && e.Seq <= last {
			t.Fatalf("FetchRange is not ascending: %d after %d", e.Seq, last)
		}
		last = e.Seq
		fetched++
		if !e.IngestTS.IsZero() {
			withIngest++
		}
	}
	if err := iter.Err(); err != nil {
		t.Fatal(err)
	}
	if fetched != lo {
		t.Errorf("FetchRange returned %d entries but CountRange said %d over the same window", fetched, lo)
	}
	// Ingest timestamps drive the latency histogram and the ordering check. If
	// the ingest pipeline were missing they would all be zero.
	if withIngest == 0 && fetched > 0 {
		t.Error("no document carried an ingest timestamp, so latency and ordering would be blind: is the index default_pipeline set?")
	}
}

// TestESMappingMatchesTestbed stops the shipped mapping and the adapter's
// queries from drifting apart.
//
// This needs no cluster, so it runs in the ordinary suite. If the testbed
// creates an index whose fields differ from what the adapter queries, every
// sequence comes back absent, and that reads as total loss against a healthy
// pipeline rather than as a configuration mistake.
func TestESMappingMatchesTestbed(t *testing.T) {
	path := filepath.Join("..", "..", "testbed", "elasticsearch-mapping.json")
	onDisk, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading %s: %v", path, err)
	}

	sink, err := NewElasticsearch(ElasticsearchConfig{Addr: "http://unused", Index: "unused"})
	if err != nil {
		t.Fatal(err)
	}

	var fromFile, fromCode any
	if err := json.Unmarshal(onDisk, &fromFile); err != nil {
		t.Fatalf("%s is not valid JSON: %v", path, err)
	}
	if err := json.Unmarshal([]byte(sink.Mapping()), &fromCode); err != nil {
		t.Fatalf("Mapping() is not valid JSON: %v", err)
	}

	if !reflect.DeepEqual(fromFile, fromCode) {
		t.Errorf("the testbed mapping and Mapping() have drifted apart\n on disk: %s\n in code: %s", onDisk, sink.Mapping())
	}
}
