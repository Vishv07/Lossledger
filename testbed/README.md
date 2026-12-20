# The testbed

Composed pipelines for measuring what a collector actually delivers. Nothing in
them is configured to help the harness: the canary is just another log line on
the way through.

Three cells exist today, all with Vector as the collector:

| cell | compose file | store |
|---|---|---|
| ClickHouse | `vector-clickhouse.compose.yaml` | ClickHouse on `localhost:18123` |
| Elasticsearch | `vector-elasticsearch.compose.yaml` | Elasticsearch on `localhost:19200` |
| Loki | `vector-loki.compose.yaml` | Loki on `localhost:13100` |

The parsing half of all three Vector configs is deliberately identical. A matrix
compares stores, so anything differing between cells other than the store is a
confound.

## Running it

```sh
export CANARY_DIR=/tmp/ll-canary && mkdir -p $CANARY_DIR
set -a && . testbed/versions.lock && set +a
docker compose -f testbed/vector-clickhouse.compose.yaml up -d
```

**Sourcing `versions.lock` is required, including to tear down.** The image
names use `${VAR:?...}` so a run can never silently measure a different version
than the lock file names. The cost is that `docker compose down` also refuses
to parse the file without the variables set, and it fails quietly enough to
look like it worked. If containers survive a teardown, this is why.

ClickHouse listens on `localhost:18123` with user and password `lossledger`.
Change the port with `CLICKHOUSE_HTTP_PORT` if that clashes.

Vector exports its own metrics on `localhost:19598/metrics`
(`VECTOR_METRICS_PORT` to change it). These are the collector's own books, and
reading them beside a verdict is what turns "lines are missing" into "the
collector did not notice", which is a different and much stronger claim:

```sh
curl -s localhost:19598/metrics | grep -E '^vector_component_(received|sent|discarded)_events_total|^vector_files_added_total'
```

The value is the token after the closing brace. Vector appends a millisecond
timestamp, so the last field on each line is that timestamp, not the count.

Emit through it, then verify:

```sh
export LOSSLEDGER_HMAC_KEY=testbed-key
lossledger emit   -dir $CANARY_DIR -src node-a -count 2000 -rate 500 -i-know
lossledger verify -clickhouse http://127.0.0.1:18123 \
  -clickhouse-user lossledger -clickhouse-password lossledger \
  -src node-a -epoch <the epoch emit printed>
```

Tear down with `docker compose -f testbed/vector-clickhouse.compose.yaml down -v`.
The `-v` matters: without it Vector's checkpoint survives and the next run
resumes mid-file rather than starting clean.

## Why it is shaped this way

**Versions are pinned in `versions.lock`.** A finding names the version it was
measured on. A cell whose software changed underneath it is not reproducible,
and a result that cannot be reproduced is not a finding.

**Vector runs close to its defaults.** The point of a matrix cell is to measure
what a collector does as people actually run it. `glob_minimum_cooldown_ms` is
left at its default of 60000.

It was once left there because that default looked like the subject of the
first finding: a file living for less time than the cooldown can be gone before
Vector ever looks at it. **That theory was measured and is false.** Dropping
the cooldown to 1000, a sixty-fold reduction, changes the result not at all,
and Vector reports zero of the file deletions it is supposedly missing. The
default stays because it is the default, not because it explains anything.

**Every loss figure measured before 1 Dec 2026 is void, including the ones that
were in this file.** `lossledger emit` ignored `-rate` whenever `-count` was
given: it wrote as fast as the disk allowed while printing the rate it was
supposedly using. So every rotation interval computed from lines-per-second was
fiction, and arms labelled 30 or 60 seconds per rotation were milliseconds
apart.

That is also why no setting ever changed the outcome. The cooldown at 60000 or
1000, `oldest_first` either way, two Vector versions 21 releases apart: all
returned exactly `keep` x lines-per-file. Nothing about file discovery can
matter when files live for milliseconds.

The emitter is fixed. The question it was meant to answer is still open: does a
collector lose data when a log file is rotated and deleted at a realistic
interval? There is currently no evidence either way, so do not quote a loss
rate from this testbed.

Anything tuned away from a default is named in the scenario and reported beside
the result, never applied quietly.

**The ClickHouse healthcheck queries the canary table**, not just the server. A
store that is reachable but has no table would report every sequence as
missing, which is a total-loss verdict against a pipeline that is working.

**The Vector sink blocks rather than drops when its buffer fills.** A collector
that silently dropped on overflow would make the testbed the source of loss the
harness then attributes to the pipeline, which is the confusion this exists to
avoid.

**Compose projects are prefixed `ll-gauntlet-`** so a sweeper can find what a
crashed run left behind and never touch a project it did not create.

## What this has established

An end-to-end run of 2,000 events arrived complete: 2,000 distinct sequences,
1 through 2,000, final line intact. Deleting rows from the store afterwards
produced `MISSING ranges 640-689, 1200-1203`, exactly the sequences removed,
and a fresh run then reported CLEAN with no false positives.

Both directions matter. A tool that cannot find loss is useless, and one that
invents it is worse.

## The Elasticsearch cell

```sh
export CANARY_DIR=/tmp/ll-canary && mkdir -p $CANARY_DIR
set -a && . testbed/versions.lock && set +a
docker compose -f testbed/vector-elasticsearch.compose.yaml up -d

export LOSSLEDGER_HMAC_KEY=es-testbed
lossledger emit   -dir $CANARY_DIR -src node-es -count 2000 -rate 400 -i-know
lossledger verify -elasticsearch http://127.0.0.1:19200 \
  -src node-es -epoch <the epoch emit printed>
```

**The index is created explicitly, by a bootstrap container, and that is
load-bearing.** Under dynamic mapping Elasticsearch maps `src` and `ep` as
analysed text, the adapter's term queries then match nothing, and every
sequence is reported absent: a total-loss verdict against a pipeline that is
working perfectly. `elasticsearch-mapping.json` holds the mapping, and a unit
test fails if it drifts from what the adapter queries.

`ingest_ts` is stamped by an ingest pipeline on the index, not by Vector, so
the value is the store's own clock. A timestamp written by the collector would
record when the line was parsed, which is the wrong side of the boundary this
project measures.

Security is disabled on the node. It is a throwaway single node on localhost,
and TLS plus a bootstrap password would add two failure modes per run without
changing what is measured. The healthcheck accepts yellow cluster health,
because a single node can never allocate replicas and would never go green.

### What this cell has established

Verified against a real Elasticsearch 9.5.7 through a real Vector:

- The shared conformance suite passes in full.
- An end-to-end run of 2,000 events arrived complete: 2,000 distinct
  sequences, `hasFinal=true`, `finalSeq=2000`, and all 12,559 documents
  (canary, continuation and final) carried an ingest timestamp.
- Deleting documents afterwards produced `MISSING ranges 300-349, 1500-1502`,
  exactly the 53 sequences removed, with `false_missing_total` at zero.

### Known characteristic: ORDER findings on this cell

A lossy run against Elasticsearch also reports ORDER, and the count should not
be read as a measure of reordering in the stream.

Ordering is only evaluated where the verifier fetched per-sequence detail, and
detail is fetched only on ranges that bisection already found disagreeing. So a
clean run never has its ordering checked at all, and a lossy run has it checked
only around the gaps. The count reflects where bisection looked.

Elasticsearch bulk indexing can genuinely reorder documents relative to
sequence order, so these findings are not obviously false either. Both effects
are present and they are not yet separated. **No ordering claim about this cell
is publishable until they are.**

## The Loki cell

```sh
export CANARY_DIR=/tmp/ll-canary && mkdir -p $CANARY_DIR
set -a && . testbed/versions.lock && set +a
docker compose -f testbed/vector-loki.compose.yaml up -d

export LOSSLEDGER_HMAC_KEY=loki-testbed
lossledger emit   -dir $CANARY_DIR -src node-loki -count 2000 -rate 400 -i-know
lossledger verify -loki http://127.0.0.1:13100 \
  -src node-loki -epoch <the epoch emit printed>
```

**The Loki service has no healthcheck, and that is deliberate.** The image is
distroless: no shell, no wget, no curl. A `CMD-SHELL` healthcheck fails with
`/bin/sh: no such file` on every probe, so the container is marked unhealthy
forever while Loki itself is fine, and compose then refuses to start the
collector at all. Readiness is gated by a `wait-for-loki` service instead,
which runs in an image that has a shell.

That gate polls `/ready` and matches the whole line exactly. While starting,
Loki answers `Ingester not ready: waiting for 15s after being ready`, which
contains the substring `ready` and satisfies a loose match. On a laptop it
logged `empty ring` and failed readiness for over three minutes before
settling, so the gate waits accordingly.

**`.message` is not deleted in this cell's VRL**, unlike the Elasticsearch one.
Loki stores a log line rather than a document, and the sink encodes that line
from `.message`. Deleting it pushes entries with empty bodies: labels correct,
timestamps correct, entry count correct, and every sequence unparseable, so the
verifier reports the whole epoch absent. A unit test cannot catch this, because
the double serves lines that have content.

**Per-stream rate limits are raised** well above anything a scenario produces.
They are the Loki default most likely to make a healthy collector look lossy,
so leaving them at the default would measure the store refusing writes rather
than the collector delivering them.

### What this cell has established

Verified against a real Loki 3.7.2 through a real Vector:

- The shared conformance suite passes in full.
- An end-to-end run of 2,000 events arrived complete, 2,000 of 2,000, with the
  final line intact.
- Removing a contiguous block before the collector read it produced
  `MISSING ranges 800-849`, exactly the 50 sequences removed, with
  `false_missing_total` at zero and no spurious ordering finding.

### Its sharpest edge: the lookback window

Loki is indexed by time, so a verdict is bounded by `-loki-lookback`, 24 hours
by default. Data older than the window is invisible, and invisible reads as
absent, which reads as loss. If this adapter ever reports a suspiciously round
total loss, check the window before believing it.
