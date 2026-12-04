# What is the CEM hub schema, and how far can we trust revision 7? {#cem-overview}

CEM is one PostgreSQL hub that links every customer across our source systems. It is **a design at draft revision 7**, built as four schemas, and the last round of fixes has **not yet been reviewed cold**.

- It keeps key metadata, the links between systems and daily aggregates, and always points back to the source record.[](source:intent)
- Four rules hold everywhere: UTC only, no deletes of sourced data, money only in `fin`, and idempotent loads.[](source:decisions)
- Revisions 5, 6 and 7 were checked only by the author's own tests; four questions are still open.[](source:notdone)

@answer scope="CEM schema design, draft revision 7 · PostgreSQL 17 or later on Azure · nothing loaded yet"
@meta locale=en repo_url=https://github.com/agiallombardo/cem.git repo_revision=1f4cfabdba665c4459f9ae0843792ec068715e16
@source intent title="Design spec, section 1: Intent" path=docs/superpowers/specs/2026-11-27-cem-schema-design.md lines=15:27
@source decisions title="Design spec, section 7: Decision log" path=docs/superpowers/specs/2026-11-27-cem-schema-design.md lines=377:397
@source notdone title="Design spec, section 13.1: Not done" path=docs/superpowers/specs/2026-11-27-cem-schema-design.md lines=761:764
@source utc title="Design spec, section 5.2 item 2: UTC is enforced" path=docs/superpowers/specs/2026-11-27-cem-schema-design.md lines=213:219
@source openq title="Design spec, section 6: Open questions" path=docs/superpowers/specs/2026-11-27-cem-schema-design.md lines=359:373
@source ops title="Design spec, section 11.1: Operations" path=docs/superpowers/specs/2026-11-27-cem-schema-design.md lines=616:632
@source rev7 title="Design spec, section 13.1: Revision 7 checks" path=docs/superpowers/specs/2026-11-27-cem-schema-design.md lines=809:849
@source schemas title="Design spec, section 9: Schema definitions" path=docs/superpowers/specs/2026-11-27-cem-schema-design.md lines=460:482
@source ddl title="Draft schema SQL" path=docs/superpowers/specs/2026-11-27-cem-schema-draft.sql lines=20:23

## What is in the four schemas? {#four-schemas}

@facts
| landing | Source records as received, stored as changes. 6 tables. |
| core | Normalized tables: identity, catalog, deals, tickets, alerts, health, journey. The largest layer. |
| summary | Daily rollups and the rebuild queue. 7 tables. |
| fin | All money: prices, exchange rates, labor rates, cost entries. 6 tables. |
| Totals | 4 schemas, 60 tables (5 partitioned), 45 views, 27 functions. Counted in a database built from the file.[](source:schemas) |

@diagram architecture id=cem-layers source=cem-layers.architecture.json title="CEM layers and domains"

@steps id=layer-steps
| st-sources | Source systems | Salesforce, ticketing and alert platforms keep the low-level records. | cem-layers | sources |
| st-loaders | Loaders | Each source has a loader. Loaders are a later plan, not part of this build. | cem-layers | loaders |
| st-landing | landing | Keeps every changed version of a record, written only when the payload hash changes. | cem-layers | landing |
| st-identity | Identity spine | Links each source ID to one neutral customer, with dated links. | cem-layers | identity |
| st-summary | summary | Daily rollups that dashboards read. | cem-layers | summary |

## How does data flow from a source to a dashboard? {#data-flow}

Records land, are normalized in `core`, and are rolled up by a job that triggers queue. High-volume streams (alerts, steps, journey events, measures) skip `landing`.

@diagram dataflow id=cem-lineage source=cem-lineage.dataflow.json title="CEM data lineage"

@steps id=flow-steps
| st-records | Core records | Loaders upsert here by natural key. A code map turns each system's statuses into normalized ones. | cem-lineage | records |
| st-queue | rebuild_queue | Triggers queue a rebuild when a change rewrites past days. | cem-lineage | queue |
| st-rollup | Rollup job | Claims queue rows, then rebuilds each day in one transaction. This job does not exist yet. | cem-lineage | rollup |
| st-views | Question views | Answer questions such as who is over their purchased quantity. | cem-lineage | views |

## Which rules hold everywhere? {#key-rules}

| Rule | What it means |
| --- | --- |
| UTC only | Every table refuses a write from a session not set to UTC or to an ISO date style. A day in any rollup is a UTC day.[](source:utc) |
| No deletes of sourced data | A vanished record gets `source_deleted_at` and stops counting. Offboarding checks can still see it. |
| Money only in `fin` | A separate schema lets infrastructure restrict money in one step. Money is `numeric` with a `char(3)` currency on the same row. |
| Idempotent loads | Unique (source system, source key) on every sourced table. Landing writes only when the payload hash changes. Cost entries carry a `submission_id`. |
| Dirty data is flagged | Dirty source data is loaded and flagged, not rejected. |

The loaders must still convert a source's local timestamps before they send them. The database cannot tell a wrong instant from a right one.[](source:utc)

## What has been reviewed, and what has not? {#review-status}

@callout id=review-gap level=warning title="Revisions 5, 6 and 7 were not reviewed cold"
The third cold review ran on revision 4. Its fixes (revision 6), the feed registry (revision 5), and the scale fixes and owner changes of revision 7 were checked only by tests the author wrote.
Earlier rounds found real defects in fixes that the author's own tests had passed.[](source:notdone)

| Check | Result |
| --- | --- |
| Cold reviews, rounds 1 to 3 | Data-model reviewer: blocker in all three. Scale reviewer: blocker, then fix first twice. |
| Revision 7 regression script | 14 items, all 182 result columns true.[](source:rev7) |
| Full `core.v_ticket_effective` | 2.0 to 2.1 s against a target under 2 s. {caution:Just misses} |

Timings come from data the author generated: 5,000 customers, 100,000 deals, 500,000 sold lines and 2,000,000 tickets. Nothing was timed at production volumes.

## Which questions are still open? {#open-questions}

@list id=open-list ordered=true
| Which pairs of systems share customer IDs? The owner will provide this later. The shared-key rules ship empty, and they drive discovery.
| Churn scoring. The owner will define the method later. The risk tables stay as placeholders.
| Azure tier. It is not decided. The built-in pooler is not offered on Burstable, and managed-identity sign-in through the pooler is untested.
| Past quantities follow an identity's latest customer. A divestiture would move all past history to the new owner. Should the two cases be told apart?

These are from section 6 of the spec.[](source:openq)

## What must operations run and set? {#operations}

| Job | When |
| --- | --- |
| `core.ensure_year_partitions(table, current year, 3)` | Daily, one statement per table (five), as the table owner |
| `core.analyze_partitioned_parents()` | Nightly |
| Summary jobs (not built yet) | At least hourly; read `summary.v_rebuild_pending` |

Infrastructure sets up the jobs.[](source:ops) A failed partition call raises, so `pg_cron` records a failed run.

- [ ] Set the time zone to UTC in the connection string or on the role, with an ISO date style.
- [ ] Set `plan_cache_mode = force_custom_plan` for the app and reporting roles.
- [ ] Put a time range on every query against a partitioned table.
- [ ] Alert when `core.v_partition_horizon.below_minimum` is true.
- [ ] Have the app set `cem.actor` per transaction, because the pooler pools per transaction.
