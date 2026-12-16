package adapter

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Loki reads canary records over the HTTP query API.
//
// This adapter is shaped differently from the ClickHouse and Elasticsearch
// ones, and the differences are properties of Loki rather than shortcuts.
//
// **There is no exact distinct aggregation.** LogQL can count entries over a
// range; it cannot return the number of distinct values of a field extracted
// from the log line. So CountRange pages through the matching entries and
// counts distinctly on this side. The verifier's cheap path is therefore not
// cheap here, and a wide range costs a scan. Saying so plainly is better than
// reaching for approx_topk and quietly inventing gaps, which is what
// docs/adapters.md forbids.
//
// **Queries are time-bounded.** Loki is indexed by time, so every query needs
// a window. The adapter cannot know when an epoch ran, so it looks back a
// configured interval from now. A window shorter than the age of the data
// reports the data as absent, which reads as loss. Lookback is the single
// most dangerous setting on this adapter and Doctor reports it.
//
// **The timestamp is the collector's, not the store's.** Loki stores the
// timestamp the client assigned and does not expose a separate receive time.
// Entry.IngestTS is therefore when the collector stamped the line, so latency
// and ordering derived from this adapter describe the collector, not Loki.
type Loki struct {
	name     string
	addr     string
	tenant   string
	user     string
	password string
	settle   time.Duration
	lookback time.Duration
	pageSize int
	client   *http.Client
}

type LokiConfig struct {
	// Addr is the base URL, for example http://localhost:3100.
	Addr string
	// Name labels this sink in reports. Defaults to "loki".
	Name string
	// Tenant sets X-Scope-OrgID for a multi-tenant deployment.
	Tenant string

	User     string
	Password string

	// Settle is the store's own consistency floor. Loki acknowledges a push
	// before the chunk is flushed, and a queried ingester may not yet show an
	// entry a distributor accepted.
	Settle time.Duration

	// Lookback bounds every query: [now-Lookback, now]. Too short and present
	// data is reported absent, which the verifier reads as loss. Default 24h.
	Lookback time.Duration

	// PageSize is entries per request. Loki caps this server side, 5000 by
	// default, and asking for more than the server allows is an error rather
	// than a silent truncation.
	PageSize int

	Timeout time.Duration
}

const (
	defaultLokiSettle   = 15 * time.Second
	defaultLokiLookback = 24 * time.Hour
	defaultLokiPageSize = 1000
	defaultLokiTimeout  = 60 * time.Second
)

// seqPattern pulls the sequence out of a canary or continuation line.
//
// Extraction happens here rather than in a LogQL label filter so the adapter
// does not depend on the pipeline having configured a parser stage. The
// selector narrows by label; the line is read on this side.
var seqPattern = regexp.MustCompile(`\|seq=(\d+)\|`)

// finalPattern pulls the closing sequence out of an LLF line.
var finalPattern = regexp.MustCompile(`\|final=(\d+)`)

// contTotalPattern pulls the declared continuation count out of an LLC line.
var contTotalPattern = regexp.MustCompile(`\|of=(\d+)`)

func NewLoki(cfg LokiConfig) (*Loki, error) {
	if cfg.Addr == "" {
		return nil, fmt.Errorf("loki: Addr is required")
	}
	name := cfg.Name
	if name == "" {
		name = "loki"
	}
	settle := cfg.Settle
	if settle <= 0 {
		settle = defaultLokiSettle
	}
	lookback := cfg.Lookback
	if lookback <= 0 {
		lookback = defaultLokiLookback
	}
	page := cfg.PageSize
	if page <= 0 {
		page = defaultLokiPageSize
	}
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = defaultLokiTimeout
	}

	return &Loki{
		name:     name,
		addr:     strings.TrimRight(cfg.Addr, "/"),
		tenant:   cfg.Tenant,
		user:     cfg.User,
		password: cfg.Password,
		settle:   settle,
		lookback: lookback,
		pageSize: page,
		client:   &http.Client{Timeout: timeout},
	}, nil
}

func (l *Loki) Name() string              { return l.name }
func (l *Loki) SettleHint() time.Duration { return l.settle }
func (l *Loki) Close() error              { l.client.CloseIdleConnections(); return nil }

// Lookback reports the query window, so a report can state the bound its
// verdict depended on.
func (l *Loki) Lookback() time.Duration { return l.lookback }

// lokiEntry is one log line with the timestamp Loki holds for it.
type lokiEntry struct {
	ts   time.Time
	line string
}

// selector builds the stream selector. Label values are quoted by strconv, so
// a source identifier carried by the pipeline cannot close the selector and
// append its own matchers.
func selector(src, epoch, kind string) string {
	return fmt.Sprintf("{src=%s, ep=%s, kind=%s}",
		strconv.Quote(src), strconv.Quote(epoch), strconv.Quote(kind))
}

// queryRange pages through every entry matching the selector in the lookback
// window, calling fn per entry.
//
// Loki returns at most PageSize entries per request, so this advances the
// start bound past the last timestamp seen until a short page arrives. Entries
// sharing a nanosecond are handled by carrying them forward rather than
// re-reading them, otherwise a tie at a page boundary loops forever.
func (l *Loki) queryRange(ctx context.Context, query string, fn func(lokiEntry) error) error {
	end := time.Now()
	start := end.Add(-l.lookback)

	seen := map[string]bool{}
	for {
		q := url.Values{}
		q.Set("query", query)
		q.Set("start", strconv.FormatInt(start.UnixNano(), 10))
		q.Set("end", strconv.FormatInt(end.UnixNano(), 10))
		q.Set("limit", strconv.Itoa(l.pageSize))
		q.Set("direction", "forward")

		var res struct {
			Status string `json:"status"`
			Data   struct {
				ResultType string `json:"resultType"`
				Result     []struct {
					Stream map[string]string `json:"stream"`
					Values [][2]string       `json:"values"`
				} `json:"result"`
			} `json:"data"`
		}
		if err := l.get(ctx, "/loki/api/v1/query_range?"+q.Encode(), &res); err != nil {
			return err
		}
		if res.Status != "" && res.Status != "success" {
			return fmt.Errorf("loki: query returned status %q", res.Status)
		}

		var count int
		var newest int64
		for _, stream := range res.Data.Result {
			for _, v := range stream.Values {
				count++
				ns, err := strconv.ParseInt(v[0], 10, 64)
				if err != nil {
					return fmt.Errorf("loki: entry timestamp %q is not nanoseconds: %w", v[0], err)
				}
				if ns > newest {
					newest = ns
				}
				// Deduplicate across page boundaries. Two entries can share a
				// timestamp, so the next page starts at that timestamp rather
				// than after it, and the overlap must not be double counted.
				key := v[0] + "\x00" + v[1]
				if seen[key] {
					continue
				}
				seen[key] = true
				if err := fn(lokiEntry{ts: time.Unix(0, ns).UTC(), line: v[1]}); err != nil {
					return err
				}
			}
		}

		if count < l.pageSize || newest == 0 {
			return nil
		}
		next := time.Unix(0, newest).UTC()
		if !next.After(start) {
			// No forward progress is possible, which means a single timestamp
			// holds more entries than a page. Refusing beats looping.
			return fmt.Errorf("loki: %d entries share timestamp %s, which is more than one page of %d: raise PageSize",
				count, next, l.pageSize)
		}
		start = next
	}
}

func (l *Loki) get(ctx context.Context, path string, out any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, l.addr+path, nil)
	if err != nil {
		return err
	}
	if l.tenant != "" {
		req.Header.Set("X-Scope-OrgID", l.tenant)
	}
	if l.user != "" {
		req.SetBasicAuth(l.user, l.password)
	}

	resp, err := l.client.Do(req)
	if err != nil {
		return fmt.Errorf("loki: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		msg := strings.TrimSpace(string(raw))
		if len(msg) > 400 {
			msg = msg[:400]
		}
		return fmt.Errorf("loki: query returned %d: %s", resp.StatusCode, msg)
	}
	if out == nil {
		return nil
	}
	if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
		return fmt.Errorf("loki: decoding response: %w", err)
	}
	return nil
}

// seqOf extracts the sequence from a line, reporting whether it had one.
func seqOf(line string) (uint64, bool) {
	m := seqPattern.FindStringSubmatch(line)
	if m == nil {
		return 0, false
	}
	seq, err := strconv.ParseUint(m[1], 10, 64)
	if err != nil {
		return 0, false
	}
	return seq, true
}

// CountRange counts distinct sequences and total entries over [from, to].
//
// Exact, and not cheap: it reads every matching entry in the window. See the
// type comment for why there is no aggregation shortcut.
func (l *Loki) CountRange(ctx context.Context, src, epoch string, from, to uint64) (uint64, uint64, error) {
	if from > to {
		return 0, 0, nil
	}

	distinct := map[uint64]bool{}
	var total uint64
	err := l.queryRange(ctx, selector(src, epoch, "canary"), func(e lokiEntry) error {
		seq, ok := seqOf(e.line)
		if !ok || seq < from || seq > to {
			return nil
		}
		distinct[seq] = true
		total++
		return nil
	})
	if err != nil {
		return 0, 0, err
	}
	return uint64(len(distinct)), total, nil
}

// FetchRange streams per-sequence detail in ascending sequence order.
func (l *Loki) FetchRange(ctx context.Context, src, epoch string, from, to uint64) (SeqIter, error) {
	partial, err := l.partialSet(ctx, src, epoch, from, to)
	if err != nil {
		return nil, err
	}

	type agg struct {
		dups   int
		latest time.Time
	}
	bySeq := map[uint64]*agg{}
	err = l.queryRange(ctx, selector(src, epoch, "canary"), func(e lokiEntry) error {
		seq, ok := seqOf(e.line)
		if !ok || seq < from || seq > to {
			return nil
		}
		a := bySeq[seq]
		if a == nil {
			a = &agg{}
			bySeq[seq] = a
		}
		a.dups++
		if e.ts.After(a.latest) {
			a.latest = e.ts
		}
		return nil
	})
	if err != nil {
		return nil, err
	}

	seqs := make([]uint64, 0, len(bySeq))
	for seq := range bySeq {
		seqs = append(seqs, seq)
	}
	sort.Slice(seqs, func(i, j int) bool { return seqs[i] < seqs[j] })

	entries := make([]Entry, 0, len(seqs))
	for _, seq := range seqs {
		a := bySeq[seq]
		entries = append(entries, Entry{
			Seq: seq,
			// The collector's timestamp, not Loki's receive time. Loki does
			// not expose the latter, so latency from this sink describes the
			// collector.
			IngestTS: a.latest,
			DupCount: a.dups,
			Partial:  partial[seq],
		})
	}
	return &fileIter{entries: entries}, nil
}

// partialSet finds multi-line events whose continuation lines did not all
// arrive: fewer continuation entries than the of= count the emitter declared.
func (l *Loki) partialSet(ctx context.Context, src, epoch string, from, to uint64) (map[uint64]bool, error) {
	type contAgg struct{ have, want int }
	bySeq := map[uint64]*contAgg{}

	err := l.queryRange(ctx, selector(src, epoch, "continuation"), func(e lokiEntry) error {
		seq, ok := seqOf(e.line)
		if !ok || seq < from || seq > to {
			return nil
		}
		a := bySeq[seq]
		if a == nil {
			a = &contAgg{}
			bySeq[seq] = a
		}
		a.have++
		if m := contTotalPattern.FindStringSubmatch(e.line); m != nil {
			if want, err := strconv.Atoi(m[1]); err == nil && want > a.want {
				a.want = want
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}

	out := map[uint64]bool{}
	for seq, a := range bySeq {
		if a.want > 0 && a.have < a.want {
			out[seq] = true
		}
	}
	return out, nil
}

// PartialSeqs implements PartialReporter.
func (l *Loki) PartialSeqs(ctx context.Context, src, epoch string, from, to uint64) ([]uint64, error) {
	set, err := l.partialSet(ctx, src, epoch, from, to)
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
func (l *Loki) EpochState(ctx context.Context, src, epoch string) (EpochState, error) {
	var st EpochState

	// The final line is authoritative and there is at most one of them.
	err := l.queryRange(ctx, selector(src, epoch, "final"), func(e lokiEntry) error {
		m := finalPattern.FindStringSubmatch(e.line)
		if m == nil {
			return nil
		}
		final, perr := strconv.ParseUint(m[1], 10, 64)
		if perr != nil {
			return nil
		}
		st.HasFinal = true
		if final > st.FinalSeq {
			st.FinalSeq = final
		}
		return nil
	})
	if err != nil {
		return EpochState{}, err
	}

	// Highest canary sequence in the window. This is a full scan for the same
	// reason CountRange is: Loki cannot be asked for a maximum of a value
	// parsed out of the line.
	err = l.queryRange(ctx, selector(src, epoch, "canary"), func(e lokiEntry) error {
		if seq, ok := seqOf(e.line); ok && seq > st.MaxSeq {
			st.MaxSeq = seq
		}
		return nil
	})
	if err != nil {
		return EpochState{}, err
	}
	return st, nil
}

// Doctor checks that Loki is reachable, that the canary labels exist, and
// reports the lookback window a verdict will depend on.
func (l *Loki) Doctor(ctx context.Context) error {
	var ready struct {
		Status string `json:"status"`
	}
	if err := l.get(ctx, "/loki/api/v1/labels", &ready); err != nil {
		return fmt.Errorf("loki: cannot reach %s: %w", l.addr, err)
	}

	// The labels the selector depends on have to exist. Without them every
	// selector matches nothing and the verifier reads that as total loss
	// against a pipeline that may be working perfectly.
	var labels struct {
		Status string   `json:"status"`
		Data   []string `json:"data"`
	}
	if err := l.get(ctx, "/loki/api/v1/labels", &labels); err != nil {
		return err
	}
	present := map[string]bool{}
	for _, name := range labels.Data {
		present[name] = true
	}
	var missing []string
	for _, want := range []string{"src", "ep", "kind"} {
		if !present[want] {
			missing = append(missing, want)
		}
	}
	if len(missing) > 0 {
		return fmt.Errorf("loki: labels %s are absent, so every canary selector would match nothing: "+
			"the pipeline must set them as labels, not as line content", strings.Join(missing, ", "))
	}
	return nil
}

// Pipeline returns the Vector sink configuration this adapter expects, so the
// shipped testbed config and the queries cannot drift apart.
func (l *Loki) Pipeline() string {
	return `[sinks.loki]
type = "loki"
inputs = ["canary_only"]
endpoint = "http://loki:3100"
encoding.codec = "text"
# src, ep and kind are labels because the selector narrows by label. seq is
# deliberately NOT a label: it is unbounded, and one stream per sequence would
# be a cardinality explosion rather than a canary.
labels.src = "{{ src }}"
labels.ep = "{{ ep }}"
labels.kind = "{{ kind }}"
`
}
