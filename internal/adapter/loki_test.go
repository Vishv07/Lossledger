package adapter

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"regexp"
	"sort"
	"strconv"
	"sync"
	"testing"
	"time"
)

// fakeLoki answers query_range with the same semantics a real Loki does:
// entries bounded by the start and end nanoseconds, at most limit per
// response, ascending for direction=forward, and grouped per stream.
//
// What this proves: the adapter builds valid selectors, pages correctly,
// extracts sequences from line content, and satisfies the shared conformance
// suite.
//
// What it does not prove: that a real Loki agrees. The double shares this
// adapter's understanding and would share any misunderstanding, which is why
// the integration test exists separately.
type fakeLoki struct {
	mu      sync.Mutex
	entries []lokiRow

	labels   []string
	failWith int
	// requests counts query_range calls, so a test can assert that paging
	// actually happened rather than assuming it did.
	requests int
}

type lokiRow struct {
	src, ep, kind string
	line          string
	ts            time.Time
}

var selectorLabel = regexp.MustCompile(`(\w+)="([^"]*)"`)

func newFakeLoki(t *testing.T) (*fakeLoki, *Loki) {
	t.Helper()
	f := &fakeLoki{labels: []string{"src", "ep", "kind"}}
	srv := httptest.NewServer(f)
	t.Cleanup(srv.Close)

	sink, err := NewLoki(LokiConfig{
		Addr:     srv.URL,
		Settle:   time.Second,
		Lookback: time.Hour,
		PageSize: 100,
	})
	if err != nil {
		t.Fatalf("NewLoki: %v", err)
	}
	return f, sink
}

// insert adds canary lines the way the pipeline under test would have.
func (f *fakeLoki) insert(src, ep string, seqs []uint64, dups map[uint64]int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	base := time.Now().Add(-30 * time.Minute)
	for i, seq := range seqs {
		n := 1
		if d, ok := dups[seq]; ok {
			n = d
		}
		for j := 0; j < n; j++ {
			f.entries = append(f.entries, lokiRow{
				src: src, ep: ep, kind: "canary",
				line: fmt.Sprintf("LL1|src=%s|ep=%s|seq=%d|ts=1|shape=plain|hmac=abcdef012345", src, ep, seq),
				// Distinct timestamps per entry, so paging has something to
				// advance past.
				ts: base.Add(time.Duration(i*len(seqs)+j) * time.Millisecond),
			})
		}
	}
}

func (f *fakeLoki) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	if f.failWith != 0 {
		code := f.failWith
		f.failWith = 0
		f.mu.Unlock()
		w.WriteHeader(code)
		_, _ = w.Write([]byte(`{"status":"error"}`))
		return
	}
	labels := append([]string(nil), f.labels...)
	f.mu.Unlock()

	switch r.URL.Path {
	case "/loki/api/v1/labels":
		writeLokiJSON(w, map[string]any{"status": "success", "data": labels})
		return
	case "/loki/api/v1/query_range":
	default:
		w.WriteHeader(http.StatusNotFound)
		return
	}

	q := r.URL.Query()
	want := map[string]string{}
	for _, m := range selectorLabel.FindAllStringSubmatch(q.Get("query"), -1) {
		want[m[1]] = m[2]
	}
	start, _ := strconv.ParseInt(q.Get("start"), 10, 64)
	end, _ := strconv.ParseInt(q.Get("end"), 10, 64)
	limit, _ := strconv.Atoi(q.Get("limit"))
	if limit <= 0 {
		limit = 100
	}

	f.mu.Lock()
	f.requests++
	var matched []lokiRow
	for _, e := range f.entries {
		if want["src"] != "" && e.src != want["src"] {
			continue
		}
		if want["ep"] != "" && e.ep != want["ep"] {
			continue
		}
		if want["kind"] != "" && e.kind != want["kind"] {
			continue
		}
		ns := e.ts.UnixNano()
		// Loki's range is inclusive of start and exclusive of end, and the
		// adapter pages by advancing start to the last timestamp seen, so an
		// inclusive start is what makes the overlap it deduplicates appear.
		if ns < start || ns >= end {
			continue
		}
		matched = append(matched, e)
	}
	f.mu.Unlock()

	sort.Slice(matched, func(i, j int) bool { return matched[i].ts.Before(matched[j].ts) })
	if len(matched) > limit {
		matched = matched[:limit]
	}

	values := make([][2]string, 0, len(matched))
	for _, e := range matched {
		values = append(values, [2]string{strconv.FormatInt(e.ts.UnixNano(), 10), e.line})
	}
	writeLokiJSON(w, map[string]any{
		"status": "success",
		"data": map[string]any{
			"resultType": "streams",
			"result": []any{map[string]any{
				"stream": map[string]string{"src": want["src"], "ep": want["ep"], "kind": want["kind"]},
				"values": values,
			}},
		},
	})
}

func writeLokiJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}

// TestLokiConformance runs the shared specification, the same suite every
// other adapter is held to.
func TestLokiConformance(t *testing.T) {
	f, sink := newFakeLoki(t)
	Conformance{
		Sink: sink,
		Seed: func(ctx context.Context, src, epoch string, seqs []uint64, dups map[uint64]int) error {
			f.insert(src, epoch, seqs, dups)
			return nil
		},
	}.Run(t)
}

func TestLokiRejectsBadConfig(t *testing.T) {
	if _, err := NewLoki(LokiConfig{}); err == nil {
		t.Fatal("expected an error without Addr")
	}
}

// TestLokiPagesBeyondOnePage is the point of the paging loop. Loki caps
// entries per response, so a range wider than one page has to be walked, and
// a bug there silently truncates the count into invented loss.
func TestLokiPagesBeyondOnePage(t *testing.T) {
	f, sink := newFakeLoki(t)

	const n = 250 // PageSize is 100 in the fixture, so this needs three pages.
	seqs := make([]uint64, 0, n)
	for i := uint64(1); i <= n; i++ {
		seqs = append(seqs, i)
	}
	f.insert("s", "e", seqs, nil)

	before := f.requests
	distinct, total, err := sink.CountRange(context.Background(), "s", "e", 1, n)
	if err != nil {
		t.Fatal(err)
	}
	if distinct != n || total != n {
		t.Errorf("CountRange = (%d distinct, %d total), want (%d, %d): paging truncated the scan", distinct, total, n, n)
	}
	if got := f.requests - before; got < 3 {
		t.Errorf("issued %d requests for %d entries at 100 per page, want at least 3", got, n)
	}
}

// TestLokiRefusesWhenAPageCannotAdvance guards the one way this paging loop
// could hang: more entries sharing a single nanosecond than fit in a page.
// Refusing is correct; looping forever or silently truncating is not.
func TestLokiRefusesWhenAPageCannotAdvance(t *testing.T) {
	f, sink := newFakeLoki(t)

	f.mu.Lock()
	at := time.Now().Add(-10 * time.Minute)
	for i := 0; i < 150; i++ { // more than the 100 page size
		f.entries = append(f.entries, lokiRow{
			src: "s", ep: "e", kind: "canary",
			line: fmt.Sprintf("LL1|src=s|ep=e|seq=%d|ts=1|shape=plain|hmac=abcdef012345", i+1),
			ts:   at, // every entry on the same nanosecond
		})
	}
	f.mu.Unlock()

	_, _, err := sink.CountRange(context.Background(), "s", "e", 1, 150)
	if err == nil {
		t.Fatal("expected a refusal when a single timestamp holds more than one page")
	}
	if !contains(err.Error(), "PageSize") {
		t.Errorf("the error should say how to fix it, got: %v", err)
	}
}

// TestLokiLookbackBoundsTheQuery is the adapter's sharpest edge. Loki is time
// indexed, so data older than the window is invisible, and invisible reads as
// absent, which reads as loss.
func TestLokiLookbackBoundsTheQuery(t *testing.T) {
	f, sink := newFakeLoki(t)

	f.mu.Lock()
	f.entries = append(f.entries,
		lokiRow{src: "s", ep: "e", kind: "canary",
			line: "LL1|src=s|ep=e|seq=1|ts=1|shape=plain|hmac=abcdef012345",
			ts:   time.Now().Add(-10 * time.Minute)}, // inside the 1h window
		lokiRow{src: "s", ep: "e", kind: "canary",
			line: "LL1|src=s|ep=e|seq=2|ts=1|shape=plain|hmac=abcdef012345",
			ts:   time.Now().Add(-10 * time.Hour)}, // outside it
	)
	f.mu.Unlock()

	distinct, _, err := sink.CountRange(context.Background(), "s", "e", 1, 2)
	if err != nil {
		t.Fatal(err)
	}
	if distinct != 1 {
		t.Errorf("distinct = %d, want 1: only the entry inside the lookback window is visible", distinct)
	}

	// Widen the window and the older entry appears, which is the whole point:
	// the verdict depends on this setting, so it has to be reportable.
	wide, err := NewLoki(LokiConfig{Addr: sink.addr, Lookback: 24 * time.Hour, PageSize: 100})
	if err != nil {
		t.Fatal(err)
	}
	distinct, _, err = wide.CountRange(context.Background(), "s", "e", 1, 2)
	if err != nil {
		t.Fatal(err)
	}
	if distinct != 2 {
		t.Errorf("with a 24h lookback distinct = %d, want 2", distinct)
	}
	if wide.Lookback() != 24*time.Hour {
		t.Errorf("Lookback() = %v, want 24h: a report must be able to state the window it depended on", wide.Lookback())
	}
}

// TestLokiDoctorCatchesMissingLabels matters because a deployment that puts
// src in the line rather than in a label answers every selector with nothing,
// and the verifier reads that as total loss.
func TestLokiDoctorCatchesMissingLabels(t *testing.T) {
	f, sink := newFakeLoki(t)
	f.mu.Lock()
	f.labels = []string{"src", "kind"} // ep absent
	f.mu.Unlock()

	err := sink.Doctor(context.Background())
	if err == nil {
		t.Fatal("Doctor passed with a required label missing, so every sequence would be reported absent")
	}
	if !contains(err.Error(), "ep") {
		t.Errorf("the error should name the missing label, got: %v", err)
	}
}

func TestLokiSurfacesServerErrors(t *testing.T) {
	f, sink := newFakeLoki(t)
	f.mu.Lock()
	f.failWith = http.StatusServiceUnavailable
	f.mu.Unlock()

	if _, _, err := sink.CountRange(context.Background(), "s", "e", 1, 10); err == nil {
		t.Fatal("a 503 must not be reported as a clean zero count")
	}
}

func TestLokiEpochState(t *testing.T) {
	f, sink := newFakeLoki(t)
	f.insert("s", "e", []uint64{1, 2, 3}, nil)
	f.mu.Lock()
	f.entries = append(f.entries, lokiRow{
		src: "s", ep: "e", kind: "final",
		line: "LLF|src=s|ep=e|ts=1|final=3|hmac=abcdef012345",
		ts:   time.Now().Add(-5 * time.Minute),
	})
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

// TestLokiSelectorQuotesLabelValues checks that a source identifier carried by
// the pipeline cannot close the selector and append matchers of its own.
func TestLokiSelectorQuotesLabelValues(t *testing.T) {
	got := selector(`s"} | line_format "`, "e", "canary")
	if contains(got, `s"}`) && !contains(got, `s\"}`) {
		t.Errorf("selector did not escape the quote in the label value: %s", got)
	}
	if !contains(got, `kind="canary"`) {
		t.Errorf("selector lost its kind matcher: %s", got)
	}
}

func contains(haystack, needle string) bool {
	return len(needle) == 0 || (len(haystack) >= len(needle) &&
		func() bool {
			for i := 0; i+len(needle) <= len(haystack); i++ {
				if haystack[i:i+len(needle)] == needle {
					return true
				}
			}
			return false
		}())
}
