package adapter

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"testing"
	"time"
)

// These tests run against a real Loki, which is the only thing that can settle
// whether the adapter's selectors and paging mean what the unit tests assume.
//
// The unit tests use a double that answers query_range with the same
// semantics. That proves the adapter builds valid selectors and pages
// correctly. It cannot prove Loki agrees, and in one case it did not: the
// double served lines with content while the testbed's Vector config pushed
// empty ones, so every sequence was unparseable and the whole epoch read as
// absent. Only a real run catches that.
//
// Skipped unless LOSSLEDGER_LOKI_ADDR is set, so the ordinary suite and CI
// need no Docker:
//
//	export CANARY_DIR=/tmp/ll-canary && mkdir -p $CANARY_DIR
//	set -a && . testbed/versions.lock && set +a
//	docker compose -f testbed/vector-loki.compose.yaml up -d
//	LOSSLEDGER_LOKI_ADDR=http://127.0.0.1:13100 go test ./internal/adapter/ -run LokiIntegration -v
const lokiAddrEnv = "LOSSLEDGER_LOKI_ADDR"

func liveLoki(t *testing.T) (*Loki, string) {
	t.Helper()
	addr := os.Getenv(lokiAddrEnv)
	if addr == "" {
		t.Skipf("set %s to run against a real Loki", lokiAddrEnv)
	}

	sink, err := NewLoki(LokiConfig{
		Addr:     addr,
		Settle:   3 * time.Second,
		Lookback: time.Hour,
		PageSize: 1000,
		Timeout:  60 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := sink.Doctor(context.Background()); err != nil {
		t.Fatalf("the Loki at %s is not usable: %v", addr, err)
	}
	return sink, addr
}

// lokiPush writes entries directly, standing in for the pipeline. The suite
// never writes through the adapter, which has no write method by design.
func lokiPush(t *testing.T, addr string, streams []map[string]any) {
	t.Helper()
	if len(streams) == 0 {
		return
	}
	body, err := json.Marshal(map[string]any{"streams": streams})
	if err != nil {
		t.Fatal(err)
	}

	req, err := http.NewRequest(http.MethodPost, addr+"/loki/api/v1/push", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := (&http.Client{Timeout: 60 * time.Second}).Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	// Loki answers 204 on a successful push.
	if resp.StatusCode != http.StatusNoContent && resp.StatusCode != http.StatusOK {
		buf := make([]byte, 2048)
		n, _ := resp.Body.Read(buf)
		t.Fatalf("push returned %d: %s", resp.StatusCode, buf[:n])
	}

	// Loki acknowledges a push before the entry is necessarily queryable. The
	// conformance suite's seed contract is synchronous, so wait for the
	// ingester rather than racing it.
	time.Sleep(1500 * time.Millisecond)
}

// TestLokiIntegrationConformance runs the shared specification against a real
// Loki. This is the test that upgrades the adapter from "passes against a
// double" to "verified".
func TestLokiIntegrationConformance(t *testing.T) {
	sink, addr := liveLoki(t)

	Conformance{
		Sink: sink,
		// Its own source per run, so the suite needs no clean store and will
		// not disturb data a scenario already produced.
		Src: fmt.Sprintf("conformance-%d", time.Now().UnixNano()),
		Seed: func(ctx context.Context, src, epoch string, seqs []uint64, dups map[uint64]int) error {
			// One stream per (src, ep, kind), which is how the pipeline labels
			// them. seq stays in the line: as a label it would be unbounded.
			var values [][2]string
			base := time.Now().Add(-10 * time.Minute)
			n := 0
			for _, seq := range seqs {
				copies := 1
				if d, ok := dups[seq]; ok {
					copies = d
				}
				for i := 0; i < copies; i++ {
					ts := base.Add(time.Duration(n) * time.Millisecond)
					n++
					values = append(values, [2]string{
						fmt.Sprintf("%d", ts.UnixNano()),
						fmt.Sprintf("LL1|src=%s|ep=%s|seq=%d|ts=1|shape=plain|hmac=abcdef012345", src, epoch, seq),
					})
				}
			}
			if len(values) == 0 {
				return nil
			}
			lokiPush(t, addr, []map[string]any{{
				"stream": map[string]string{"src": src, "ep": epoch, "kind": "canary"},
				"values": values,
			}})
			return nil
		},
	}.Run(t)
}

// TestLokiIntegrationAgainstPipelineData verifies the adapter against entries
// a real Vector produced, rather than entries the test pushed. The difference
// is what caught the empty-line bug: Vector decides the line encoding, and a
// mismatch there is invisible to a test that writes its own lines.
func TestLokiIntegrationAgainstPipelineData(t *testing.T) {
	sink, _ := liveLoki(t)
	ctx := context.Background()

	src := os.Getenv("LOSSLEDGER_LOKI_SRC")
	epoch := os.Getenv("LOSSLEDGER_LOKI_EPOCH")
	if src == "" || epoch == "" {
		t.Skip("set LOSSLEDGER_LOKI_SRC and LOSSLEDGER_LOKI_EPOCH to a run the pipeline produced")
	}

	state, err := sink.EpochState(ctx, src, epoch)
	if err != nil {
		t.Fatalf("EpochState: %v", err)
	}
	t.Logf("epoch state: hasFinal=%v finalSeq=%d maxSeq=%d", state.HasFinal, state.FinalSeq, state.MaxSeq)
	if state.MaxSeq == 0 {
		t.Fatal("Loki holds no canary entries for this source and epoch; is the lookback window wide enough?")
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
	// whole, so a disagreement about inclusive bounds surfaces here.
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
	for iter.Next() {
		e := iter.Entry()
		if last != 0 && e.Seq <= last {
			t.Fatalf("FetchRange is not ascending: %d after %d", e.Seq, last)
		}
		last = e.Seq
		fetched++
	}
	if err := iter.Err(); err != nil {
		t.Fatal(err)
	}
	if fetched != lo {
		t.Errorf("FetchRange returned %d entries but CountRange said %d over the same window", fetched, lo)
	}
}
