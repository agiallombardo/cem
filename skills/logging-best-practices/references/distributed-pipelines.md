# Distributed Logging Pipelines

For many services/hosts or high volume. A single service on one host with journald/stdout + rotation does **not** need this — don't build it speculatively.

## Clarify first

- Peak lines/sec and bytes/sec (and the incident multiplier — a bad deploy at DEBUG can be an order of magnitude or more above normal; measure DEBUG volume in staging)
- Structured vs. free text sources
- Query latency needed (seconds for live debugging vs. minutes for forensics)
- Retention and compliance obligations
- Loss tolerance: best-effort ops logs vs. every-line-is-evidence audit logs

## Stages and trade-offs

| Stage | Default | Alternative | Trade-off |
|---|---|---|---|
| Collection | Node/sidecar agent (Fluent Bit, Vector, Fluentd, OTel Collector, Filebeat) tailing stdout/files | App SDK shipping directly | Agent keeps apps decoupled; SDK gives exact structure but couples app to transport |
| Buffer/transport | Agent's bounded disk buffer → sink | Durable bus (Kafka, Kinesis, Pub/Sub) | Add a bus when volume spikes or >1 consumer (index + archive + SIEM) |
| Index/store | Loki (indexes labels only; structured metadata and line filters for the rest; cheap) | Elasticsearch/OpenSearch (full field search; more RAM/disk) | Query richness vs. cost |
| Archive | Compressed object storage (S3/GCS/Blob) | — | Cheap long retention; slower queries |

## Behavior under stress

**Audit streams take a separate path**: disk-backed and non-dropping, with no agent rate caps or sampling. Everything below about dropping and sampling applies only to operational logs.

- **Never block the request path.** Bounded local buffers; on overflow drop or sample; **meter drops** and alert on them.
- Per-service **rate caps** at the agent, made **level-aware**: shed DEBUG and INFO first, never ERROR, FATAL, or audit. Use dynamic sampling when a source floods.
- Containers split stdout lines over ~16 KB into partial messages. Enable partial-line reassembly in the agent (Fluent Bit `docker`/`cri` multiline parsers, Vector `auto_partial_merge`), or keep events smaller.
- Make sure node log rotation (kubelet's default is 10 Mi × 5 files) can't rotate files before the agent ships them.
- **Time-based indices** with rollover; **bounded field mappings** (no dynamic keys like `user_<id>`) to avoid mapping explosions and hot shards.
- **Index labels must be low-cardinality** (`service`, `level`, `environment`, `region`). High-cardinality values (`user_id`, `request_id`) stay in the event body.
- Don't trust arrival order across hosts — sort by event `timestamp` (and a sequence if needed). Watch clock skew (NTP).
- Partition the bus by `service` or `trace_id` to keep related events together.

## Monitor the pipeline

Ingest bytes/sec and lines/sec, ship lag, bus consumer lag, buffer fullness, drop/sample rate, index rejections, query latency, and "no data from source X" gaps.

## Sizing (back-of-envelope)

- Ingest = lines/sec × bytes/line × peak multiplier. E.g. 2 KB/line × 20k lines/s ≈ 40 MB/s ≈ 3.5 TB/day.
- Hot index ≈ daily bytes × hot days × (1 + replicas + overhead).
- Cold archive ≈ daily bytes × retention days ÷ compression ratio (commonly 5–10× or more for JSON logs depending on codec; measure on a sample).
- Sampling: decide at the collector with tail-based sampling when you need whole traces, and keep `sample_rate` on events so counts stay correct.

## Retention and cost

- Tier aggressively: short hot window (days–weeks), warm/cold, then archive or delete. Example lifecycle: rollover daily or at 50 GB → warm at 7 days → cold at 30 → delete or archive at policy limit.
- Biggest cost levers, in order: don't emit it (drop noisy debug), sample successes, drop unused fields at the agent, shorten hot retention.
- Keep audit streams on their own retention policy (see [audit-logging.md](audit-logging.md)).

## Decision record

When proposing a pipeline, present a table: `Decision | Solves | Worsens | Revisit when`.
