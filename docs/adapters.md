# Writing a sink adapter

An adapter is the only part of LossLedger that knows how to ask a particular
store what it holds. Everything else works in sequence numbers.

A verdict is only as trustworthy as the adapter that produced it. An adapter
that miscounts a range turns this project into a machine for libelling
collectors, so the behaviour is pinned once in a shared suite and every adapter
is run against it.

Aim for 150 to 250 lines. Much more usually means store-specific knowledge has
leaked in that belongs in this document instead.

---

## The interface

```go
type Sink interface {
    Name() string
    CountRange(ctx, src, epoch string, from, to uint64) (distinct, total uint64, err error)
    FetchRange(ctx, src, epoch string, from, to uint64) (SeqIter, error)
    SettleHint() time.Duration
    Doctor(ctx) error
    Close() error
}
```

There is no write method, and there will not be one. The verifier is read-only
against your stores by construction rather than by discipline.

### What each method has to get right

**CountRange** is the cheap path. The verifier calls it over wide ranges and
only looks closer when the answer disagrees, so the entire cost model rests on
it being cheap.

- `distinct` counts distinct sequences. `total` counts rows. They differ by
  exactly the duplicate rows.
- Collapsing them hides every duplicate bug. Inflating `distinct` by duplicates
  invents loss somewhere else.
- **Use an exact aggregate.** An approximate distinct count makes a complete
  range occasionally look short, and the verifier then reports a gap that does
  not exist.
- Bounds are **inclusive at both ends**. An exclusive upper bound loses one
  sequence per range, and bisection multiplies that into phantom gaps at every
  level of recursion.

**FetchRange** is called only on ranges that already disagreed. Return entries
in ascending sequence order, each with a duplicate count of at least one.

**SettleHint** is your store's own consistency floor: an index refresh
interval, an async insert flush, an ingester flush. **Be honest and generous.**
Reporting a shorter delay than the store really needs is how the harness
accuses a store of losing a row it had not finished writing.

**Doctor** must verify the canary fields are *queryable*, not merely that the
connection works. A store that answers queries but cannot see the token fields
reports every sequence as absent, which is a total-loss verdict against a
pipeline that is working perfectly.

### An optional capability

```go
type PartialReporter interface {
    PartialSeqs(ctx, src, epoch string, from, to uint64) ([]uint64, error)
}
```

A multi-line event whose continuation lines were partly lost is invisible to
`CountRange`: the parent sequence arrived exactly once, so the cheap path sees
a clean range and never looks closer.

Implement this if your store can answer the question cheaply. If it cannot, do
not implement it, and reports will say partial detection was unavailable rather
than quietly claiming none were found.

---

## The conformance suite

```go
func TestMyAdapterConformance(t *testing.T) {
    adapter.Conformance{
        Sink: sink,
        Seed: func(ctx context.Context, src, epoch string, seqs []uint64, dups map[uint64]int) error {
            // Write these rows into the store, synchronously.
            return nil
        },
    }.Run(t)
}
```

It checks ten things: doctor, settle hint, an empty store, exact counting, gap
visibility, duplicates kept separate from distinct, fetch ordering, inclusive
bounds, an unknown stream returning zero rather than an error, and context
cancellation.

The suite tests itself. `conformance_test.go` runs deliberately broken adapters
through it and fails if they pass, so a suite that has stopped checking anything
is caught rather than trusted.

---

## ClickHouse

Shipped as `adapter.NewClickHouse`. It speaks the **HTTP interface** rather
than the native protocol, which keeps the project free of a database driver
dependency.

### Table

```sql
CREATE TABLE IF NOT EXISTS lossledger_canary (
  src        LowCardinality(String),
  ep         String,
  seq        UInt64,
  ts         DateTime64(9),
  shape      LowCardinality(String),
  kind       LowCardinality(String),
  cont_index UInt32 DEFAULT 0,
  cont_total UInt32 DEFAULT 0,
  ingest_ts  DateTime64(3) DEFAULT now64(3)
) ENGINE = MergeTree
ORDER BY (src, ep, seq);
```

`kind` is `canary`, `continuation` or `final`. `ingest_ts` defaults to the
server clock, which is what the latency histogram and the ordering check read.

The adapter also exposes `Schema()`, returning this statement with your
configured database and table name filled in, so the shipped schema and the
queries cannot drift apart.

### Queries it issues

| Method | Statement |
|---|---|
| CountRange | `SELECT uniqExact(seq), count() ... WHERE kind = 'canary' AND seq >= ? AND seq <= ?` |
| FetchRange | `SELECT seq, toUnixTimestamp64Milli(max(ingest_ts)), count() ... GROUP BY seq ORDER BY seq` |
| PartialSeqs | `... WHERE kind = 'continuation' GROUP BY seq HAVING count() < max(cont_total)` |
| EpochState | `SELECT countIf(kind = 'final'), ...` |
| Doctor | `SELECT 1`, then every canary column with `WHERE 1 = 0` |

`uniqExact` is deliberate. `uniq` is approximate above a threshold and would
make a complete range occasionally look short.

### Parameters, not interpolation

Values travel as `param_<name>` and are referenced as `{name:String}`, which is
ClickHouse's server-side binding. Source and epoch identifiers come from data
the pipeline carried, so a value that reached the SQL text could rewrite the
query.

Table and database names cannot be bound, so they are validated as plain
identifiers at construction and rejected otherwise.

### Configuration

```go
sink, err := adapter.NewClickHouse(adapter.ClickHouseConfig{
    Addr:     "http://localhost:8123",
    Database: "observability",
    Table:    "lossledger_canary",
    Settle:   5 * time.Second,
})
```

`Settle` defaults to 5 seconds. ClickHouse async inserts flush on a timer
(`async_insert_busy_timeout_ms`, one second by default) and a distributed table
adds more, so raise it rather than lower it if you are unsure.

### What has been verified

**Against a real ClickHouse server**, through the compose testbed:

- The shared conformance suite passes in full.
- An end-to-end run was measured: the emitter wrote 2,000 events into a
  directory, Vector tailed it and wrote rows, and the adapter counted exactly
  2,000 distinct sequences from 1 to 2,000 with the final line intact.
- Rows were then deleted from the store and the tool reported
  `MISSING ranges 640-689, 1200-1203`, which is exactly what was removed.
- A fresh clean run afterwards reported CLEAN with no false positives.

The bisection assumption is checked directly against the server: a range split
in half must count to the same total as the whole, which is where a
disagreement about inclusive bounds would surface.

Run it yourself:

```sh
export CANARY_DIR=/tmp/ll-canary && mkdir -p $CANARY_DIR
set -a && . testbed/versions.lock && set +a
docker compose -f testbed/vector-clickhouse.compose.yaml up -d

LOSSLEDGER_CH_ADDR=http://127.0.0.1:18123 go test ./internal/adapter/ -run Integration -v
```

The integration tests skip unless `LOSSLEDGER_CH_ADDR` is set, so the ordinary
suite and CI need no Docker.

### What is still not verified

A single node. Behaviour against a cluster, a distributed table, or a replica
lagging behind its leader is untested, and that is where `SettleHint` matters
most. Raise it rather than lower it if you are unsure.

---

## Elasticsearch

Shipped as `adapter.NewElasticsearch`. It speaks the **REST API** rather than
the official client, which keeps the project free of a search client
dependency.

### Mapping

`testbed/elasticsearch-mapping.json`, and `Mapping()` returns the same thing so
the two cannot drift. A unit test fails if they do.

**Create the index explicitly.** Under dynamic mapping Elasticsearch maps `src`
and `ep` as analysed `text`, the term queries below then match nothing, and
every sequence is reported absent. That is a total-loss verdict against a
pipeline that is working perfectly, and it is the single most important thing
to get right when adding this adapter to a pipeline.

`ingest_ts` should come from an ingest pipeline using `_ingest.timestamp`, so
the value is the store's clock rather than the collector's. The testbed sets
`index.default_pipeline` to do this.

### Counting distinctly, exactly

This is the one place the adapter does real work. Elasticsearch's `cardinality`
aggregation is **approximate** above `precision_threshold`, and this document
forbids an approximate distinct count: it makes a complete range occasionally
look short, and the verifier then reports a gap that does not exist.

So `CountRange` splits the range into windows no wider than 40,000, the largest
threshold Elasticsearch honours exactly, and sums the per-window counts. That
is exact because a sequence belongs to exactly one window, so the windows are
disjoint and their distinct counts add. Bounded round trips, no approximation.

### Queries it issues

| Method | Query |
|---|---|
| CountRange | `cardinality` on `seq` with `precision_threshold`, plus `track_total_hits`, per window |
| FetchRange | `composite` on `seq` ascending, with `max(ingest_ts)` and `doc_count` per bucket |
| PartialSeqs | same, over `kind: continuation`, keeping buckets whose `doc_count` is below `max(cont_total)` |
| EpochState | `max(seq)` plus a `filter` aggregation on `kind: final` |
| Doctor | `_mapping`, then every queried field under a filter that cannot match |

`composite` is used rather than `terms` because it paginates deterministically
and returns buckets in ascending key order, which is exactly the ordering
`FetchRange` must guarantee.

### What has been verified

**Against a real Elasticsearch 9.5.7**, through the compose testbed and a real
Vector:

- The shared conformance suite passes in full.
- An end-to-end run of 2,000 events arrived complete, with `hasFinal=true` and
  `finalSeq=2000`, and every document carried an ingest timestamp.
- Documents were then deleted and the tool reported
  `MISSING ranges 300-349, 1500-1502`, exactly the 53 sequences removed, with
  the integrity metric at zero.

### What is still not verified

A single node with security disabled. Behaviour against a multi-node cluster, a
data stream rather than a plain index, index lifecycle management rolling an
index mid-run, or a cross-cluster search alias is untested, and that is where
`SettleHint` matters most. Raise it rather than lower it if you are unsure.

ORDER findings on this store are not yet trustworthy; see the note in
`testbed/README.md`.

---

## Loki

Shipped as `adapter.NewLoki`. It speaks the HTTP query API, so no Loki client
dependency. This adapter is shaped differently from the other two, and the
differences are properties of Loki rather than shortcuts.

### There is no exact distinct aggregation

LogQL can count entries over a range. It cannot return the number of distinct
values of a field parsed out of the log line. So `CountRange` pages through the
matching entries and counts distinctly on this side.

**The verifier's cheap path is therefore not cheap here**, and a wide range
costs a scan. That is worth saying plainly rather than reaching for an
approximate aggregate, which this document forbids because it makes a complete
range occasionally look short and invents a gap.

### Queries are time-bounded, and that is the sharpest edge

Loki is indexed by time, so every query needs a window. The adapter cannot know
when an epoch ran, so it looks back `Lookback` from now, 24 hours by default,
exposed as `-loki-lookback`.

**Data older than the window is invisible, and invisible reads as absent, which
reads as loss.** This is the setting most likely to produce a false MISSING, so
`Lookback()` is exported for a report to state the bound its verdict depended
on. A unit test pins the behaviour in both directions.

### The timestamp is the collector's, not the store's

Loki stores the timestamp the client assigned and does not expose a separate
receive time. `Entry.IngestTS` is therefore when the collector stamped the
line, so latency and ordering derived from this sink describe the collector
rather than Loki. Treat them accordingly.

### Labels, not line content

The selector narrows by label, so the pipeline must set `src`, `ep` and `kind`
as labels. `Doctor` fails loudly if any are absent, because without them every
selector matches nothing and that reads as total loss.

`seq` is deliberately **not** a label. It is unbounded, and one stream per
sequence is a cardinality explosion rather than a canary. It stays in the line
and the adapter parses it out.

### What has been verified

**Against a real Loki 3.7.2**, through the compose testbed and a real Vector:

- The shared conformance suite passes in full.
- An end-to-end run of 2,000 events arrived complete, 2,000 of 2,000, with
  `hasFinal=true` and `finalSeq=2000`.
- A contiguous block was then removed before the collector could read it, and
  the tool reported `MISSING ranges 800-849`, exactly the 50 sequences
  removed, with the integrity metric at zero and no spurious ordering finding.

### What is still not verified

A single-binary node with filesystem storage and auth disabled. Behaviour
against a microservices deployment, a multi-tenant setup under `X-Scope-OrgID`,
object storage rather than filesystem, or an ingester under rate limiting is
untested. Per-stream rate limits in particular are the Loki default most likely
to make a healthy collector look lossy, so the testbed raises them well above
anything a scenario produces; a 429 in your deployment means something real.

---

## Fault injectors

Injectors provoke the conditions a clean run cannot reveal. They live in
`internal/fault` and are driven by emission count rather than by the clock, so
a replay fires at the same point in the stream.

| Injector | What it provokes | Needs |
|---|---|---|
| `rotatestorm` | files moving or vanishing under the collector | the emitter |
| `sinkoutage` | the store unreachable while the emitter keeps writing | container controls |
| `sigkill` | restart from a checkpoint, and the replay that follows | container controls |
| `diskpressure` | a full volume under the emitter | not implemented |

### An injector that cannot inject must refuse

This is the rule the package is built around. A no-op injection produces a
clean run that reads as a pipeline surviving a fault it was never subjected to,
which is a false negative wearing a pass. So:

- `New` rejects a zero-length outage, because that is a clean run wearing a
  fault's name.
- `Fire` returns `ErrControlUnavailable`, naming the missing control, when the
  target cannot perform the injection. A refused injection is not marked as
  fired, so it can be retried.
- `diskpressure` still refuses at construction rather than pretending to arm.

### Controls are optional interfaces, not Target methods

The emitter can rotate its own file but cannot pause a container; the testbed
can do both. Widening `Target` would force every target to stub controls it
cannot provide, and a stub that silently does nothing is exactly the failure
above. So `SinkController` and `CollectorController` are separate interfaces
and the injectors find them by assertion.

### Pause, not stop. Kill, not stop

Both choices are deliberate and neither is interchangeable.

`PauseSink` sends SIGSTOP: the container keeps its port bound and its
connections open, so the collector sees a store that accepts TCP and then
never answers, which is what an overloaded store looks like from outside.
Stopping the container refuses connections immediately, which many collectors
treat as a different and far more visible failure.

`KillCollector` sends SIGKILL: a graceful stop lets the collector flush its
buffer and write its checkpoint, which is the case that loses nothing and
proves nothing. SIGKILL leaves the checkpoint wherever it was last persisted,
and the replay on restart is the behaviour under test. Duplicates from that
replay are correct at-least-once behaviour and must classify as `DUP_REPLAY`,
never `DUP_BUG`.

### The compose control carries its own environment

`fault.Compose` shells out to the docker CLI and loads `versions.lock` itself.
That is a response to a real failure rather than a convenience: the compose
files require their pinned image variables and refuse to parse without them,
including for `pause` and `kill`, so a control invoked from a process that had
not sourced the lock file failed at the injection point, mid-run, with the
emitter already writing. Set `CanaryDir` too, for the same reason.

`Available` exists so a scenario can refuse before it emits rather than
discovering at the injection point that Docker is not running.

### What has been verified

Against the live Loki cell:

```
sinkoutage fired at emission 100, ran 5.22s: store unreachable for 5s while the emitter kept writing
sigkill    fired at emission 200, ran 3.97s: collector killed and restarted after 3s down
```

Afterwards Loki answered `ready` again and Vector was running and healthy, so
neither injector leaves the stack poisoned for the next run. The unpause runs
even when the context is cancelled, because a paused container left behind
looks exactly like a broken store.
