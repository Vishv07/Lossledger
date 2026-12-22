# LossLedger

**Double-entry bookkeeping for logs.** Sent is one side of the ledger, arrived is the other, and the books must balance.

[![LossLedger](docs/assets/hero.png)](https://getlossledger.vercel.app)

<p align="center">
  <a href="https://getlossledger.vercel.app"><b>Live demo</b></a> ·
  <a href="https://getlossledger.vercel.app/methodology">Methodology</a> ·
  <a href="https://getlossledger.vercel.app/disclosure">Disclosure policy</a>
</p>

LossLedger is a black-box, end-to-end delivery auditor for log pipelines. A tiny emitter writes sequence-numbered, signed canary lines through your real pipeline, in realistic shapes. A verifier then asks each store which sequence numbers it actually holds, and reports exact gap ranges, duplicates, ordering anomalies and delivery latency.

It never touches the pipeline under test. The emitter is just another log producer; the verifier is just another query client.

## Why this exists

Per-component drop counters can only count the drops a component notices. The losses that hurt are the ones nobody counts:

- **Discovery races.** A short-lived pod writes and exits before the agent's file-discovery interval fires. Nothing increments.
- **Rotation races.** A file rotates mid-read and the lines in the gap window vanish.
- **Semantic drops.** A source silently skips lines whose timestamp is earlier than the previous line, which stdout and stderr interleaving triggers constantly.
- **Ingest rejections.** The store rejects a document after the agent already counted it as delivered.

Documented cases:

- **grafana/alloy #7076** (Sep 2026): a user-run canary measured **199 of 5,035 entries lost over 14 hours**, because out-of-order timestamp lines were silently dropped. Zero errors reported anywhere.
- **fluent/fluent-bit #2509 and #2955**: pods silently stopped shipping for hours. "I didn't find any errors in fluent bit as well as elasticsearch." In and out counters matched while logs vanished.
- **Elastic Discuss, "Losing logs in ELK"**: logs lost "often and sometimes in a massive way" while Logstash in, filtered and out stats were "almost the same". The counters lied.
- **UK Ministry of Justice Cloud Platform** (2024-07-25): the log store stopped receiving, a human noticed via Slack about 40 minutes later, and the runbook closes with "These logs have not been recovered."

Five organisations independently built this harness internally: AWS runs release-blocking log-loss tests, Grafana built loki-canary, VictoriaMetrics built log-verifier, LinkedIn built Xinfra Monitor for Kafka, and OpenTelemetry has an open request for it. None of them ships a generic, multi-collector, real-store version, because a neutral cross-vendor auditor belongs to nobody's roadmap.

The same blind spot shows up outside logs. Prometheus answers a remote-write series carrying a duplicate label name with `204 No Content` and drops it silently, so the operator's own `samples_dropped_total` counter never moves. Where else this engine fits, and where it does not, is recorded in [docs/extensions.md](docs/extensions.md).

## Status

**M1 complete. Pre-release. Usable against ClickHouse, Elasticsearch and Loki.**

What works today:

- The LL1 wire format with HMAC signing and forward-compatible parsing
- An emitter with plain, JSON, stack-trace, oversize and interleave shape profiles, self-rotating file output and stdout output
- Epoch handling that tells a clean shutdown from a crash, so a restart never looks like a gap
- A verifier with roaring-bitmap ledgers, an adaptive settle window, a mandatory re-check, and the full anomaly taxonomy
- The `filesink` reference adapter and the self-validation gate
- Prometheus metrics and text or JSON gap reports

A ClickHouse adapter ships, along with the shared conformance suite every adapter is held to. It passes that suite **against a real ClickHouse server**, reached through a real Vector pipeline, in both directions: a clean run reports CLEAN, and rows deleted from the store come back as the exact missing ranges. See [docs/adapters.md](docs/adapters.md). Still single-node only; cluster and replica behaviour is untested.

An Elasticsearch adapter ships as well, verified the same way against a real Elasticsearch 9.5.7 through a real Vector: conformance suite green, a complete 2,000 event run, and deleted documents coming back as the exact missing ranges. Counting distinct sequences there is exact rather than approximate, which took deliberate work; see [docs/adapters.md](docs/adapters.md).

A Loki adapter ships too, verified the same way against a real Loki 3.7.2: conformance suite green, a complete 2,000 event run, and a removed block coming back as the exact missing range. Loki cannot aggregate distinct values of a field parsed from a line, so counting there is an exact scan rather than a cheap aggregate, and queries are bounded by a lookback window that a verdict depends on. Both are documented in [docs/adapters.md](docs/adapters.md).

Three compose testbeds ship under [`testbed/`](testbed/), Vector into ClickHouse, Elasticsearch and Loki, all on pinned versions.

The `sinkoutage` and `sigkill` fault injectors ship, with container controls that act on the compose testbeds, and both have been fired against a live stack. An injector that cannot perform its injection refuses loudly rather than returning a clean result, because a no-op injection reads as a pipeline surviving a fault it never faced.

Not built yet: the `diskpressure` injector, the scenario runner and report generator, and the cross-collector loss matrix.

No finding is published, and there is currently no candidate. An earlier one was withdrawn: the emitter ignored `-rate` whenever `-count` was given, so every scenario that derived a rotation interval from lines-per-second was measuring a writer going as fast as the disk allowed. That is fixed, and the measurements taken before it are void rather than merely unexplained. Under [docs/disclosure.md](docs/disclosure.md) nothing goes out until it reproduces 10 of 10 with a stated mechanism, and the maintainers of any named project hear it privately first.

`testbed/rotation-storm.sh` is the scenario if you want to run it yourself. Read its header first: it rotates far faster than any production system, and no loss figure from it should be quoted.

## Install

Prebuilt Linux binaries, amd64 and arm64, are attached to each [release](https://github.com/Vishv07/Lossledger/releases). Verify the checksum, then confirm the build is honest before you trust a verdict from it:

```sh
tar -xzf lossledger_*_linux_amd64.tar.gz
sha256sum -c checksums.txt
./lossledger selfcheck
```

`selfcheck` must print `Gate passed`. It runs two reference collectors in-tree: one copies faithfully and must come back clean, the other drops a known range and must be caught with exactly that range. A build that fails the gate cannot be trusted to judge a real pipeline.

Linux only. The Go code is portable, but fault injection and journald are not, so there is no macOS or Windows build. Build from source for local development.

## Quick start

```sh
go build -o lossledger ./cmd/lossledger
export LOSSLEDGER_HMAC_KEY="any-shared-secret"

# Check the environment.
./lossledger doctor -filesink /tmp/canary

# Emit and verify against a directory acting as a store.
mkdir -p /tmp/canary
./lossledger run -dir /tmp/canary -count 1000
```

Then prove the harness itself is honest:

```sh
./lossledger selfcheck
```

This runs two reference collectors in-tree. One copies faithfully and must come back clean. The other drops a known range, duplicates another and truncates multi-line events, and must be caught with exactly those ranges. If the gate fails, nothing this build says about a real pipeline is worth reading.

## How it decides something was lost

An accusation has to be earned twice. A sequence is only reported `MISSING` when all four hold:

1. It is at or below the epoch's expected high-water mark.
2. The sink does not hold it.
3. The adaptive settle window has elapsed, where `settle = clamp(max(sink_hint, p99_latency * 3), 5s, max_wait)`.
4. A mandatory re-query has run and it is still absent.

If a sequence we declared missing later arrives, `lossledger_false_missing_total` increments and the sequence is reclassified `LATE`. That metric must be zero in every published run. A nonzero value is a bug in this verifier, not in your pipeline, and it is treated as higher priority than any feature.

## Anomaly taxonomy

| Anomaly | Meaning | Severity, and exit code |
|---|---|---|
| `MISSING` | Absent after settle and re-check. Exact ranges reported. | 40 |
| `DUP_BUG` | Duplication outside a replay window, or past the factor bound. | 30 |
| `ORDER` | Arrival order violated sequence order, or a multi-line event arrived partially. | 20 |
| `LATE` | Arrived after settle but before max_wait. | 10 |
| `CLEAN` | Everything accounted for exactly once. | 0 |
| `DUP_REPLAY` | Expected at-least-once duplicate after a restart. Informational, never a failure. | 0 |

A harness error exits 2, deliberately below every anomaly, so a crash can never be mistaken for a finding.

## Limitations, stated up front

**Most teams tolerate one to two percent log loss without noticing**, because most log lines are never read. This tool is for teams where logs are legally or contractually load-bearing, platform teams who already build this internally, and engineers mid-incident who just found the missing line. That is a top-ten-to-twenty-percent-of-logging-operations tool plus a homelab tail. Thousands of deployments, not hundreds of thousands.

Also true of v1:

- Logs only. No metrics or traces.
- Attribution is source-side versus sink-side only. Per-hop attribution across a broker is v2.
- Linux is the target. The Go code is portable, but fault injection and journald are not.
- No remediation. LossLedger proves loss; it does not repair it.
- A clean result means this pipeline delivered these canaries under these conditions. It is not a proof that nothing is ever lost.

Canary lines cost money in billed stores. The default rate is capped at 100 lines per second per source, and at 10 lines per second a node produces roughly 864,000 lines per day.

## License

Apache-2.0.
