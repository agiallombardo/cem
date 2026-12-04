# CEM hub schema — diagrams

Diagrams of the draft schema in
[`docs/superpowers/specs/2026-11-27-cem-schema-draft.sql`](../../superpowers/specs/2026-11-27-cem-schema-draft.sql)
(revision 7), generated with [Archify](https://github.com/tt-a1i/archify) 3.3.4 and pinned to commit
`1f4cfab`. Every node cites the SQL or design-doc lines it was drawn from.

Each diagram comes in three files:

- **`.svg`** — static image, shown below and on GitHub.
- **`.html`** — the interactive version (pan, zoom, search, source links, light/dark). GitHub does not run
  HTML, so download it (**Download raw file** on the file page) and open it in a browser. It works offline.
- **`.archify.json`** — the editable source. Re-render with
  `node <archify>/bin/archify.mjs finalize <type> <file>.archify.json <out>.html --repo-root . --json`.

All diagrams passed Archify's automated checks (schema validation, source-line verification, browser
readability). None has been reviewed by a person yet.

## Architecture — layers and domains

Source systems → loaders → `landing` → the eight `core` domains → `summary` (via `rebuild_queue` and the
rollup job) → question views, web app and BI. `fin` sits beside `core`. Loaders, rollup job and `pg_cron`
are outside this build and drawn only to show who writes where.

[![Architecture](architecture.svg)](architecture.svg)

[Interactive HTML](architecture.html) · [Source](architecture.archify.json)

## Data flow — lineage

How a record travels from a source system to a dashboard: record changes through `landing`, high-volume
streams (alerts, steps, journey events, measures) straight into `core`, identity links and cut-over windows
applied at read time, and rollups rebuilt in batch from `rebuild_queue`.

[![Data flow](dataflow.svg)](dataflow.svg)

[Interactive HTML](dataflow.html) · [Source](dataflow.archify.json)

## Contract lifecycle

The states `core.v_contract`, `core.v_offboarding_due` and `core.v_offboarding_gap` compute, from in term
through renewal or offboarding to verified deactivation. The moves to `offboarding` and `offboarded` are set
by a person or loader rule; the views only report them. `lapsed_no_renewal` and `v_offboarding_suspect`
are described in the diagram's cards rather than drawn.

[![Contract lifecycle](contract-lifecycle.svg)](contract-lifecycle.svg)

[Interactive HTML](contract-lifecycle.html) · [Source](contract-lifecycle.archify.json)

## Entity-relationship diagrams

All 60 tables with every column, split by domain so each stays readable. Foreign keys that leave a
diagram end at a grey *stub* entity naming the diagram that holds the full table. Self-references and
composite unique constraints are listed in each diagram's cards. Partition children, views and functions
are not drawn.

| # | Domain | Tables | Files |
|---|---|---|---|
| 1 | Sources, normalization, identity, people, audit | 19 | [SVG](erd-1-identity-sources.svg) · [HTML](erd-1-identity-sources.html) · [source](erd-1-identity-sources.archify.json) |
| 2 | Catalog, deals, `fin` | 15 | [SVG](erd-2-catalog-deals-fin.svg) · [HTML](erd-2-catalog-deals-fin.html) · [source](erd-2-catalog-deals-fin.archify.json) |
| 3a | Tickets and SLA | 3 | [SVG](erd-3a-tickets.svg) · [HTML](erd-3a-tickets.html) · [source](erd-3a-tickets.archify.json) |
| 3b | Automation, health, journey, risk | 10 | [SVG](erd-3b-alerts-health-journey.svg) · [HTML](erd-3b-alerts-health-journey.html) · [source](erd-3b-alerts-health-journey.archify.json) |
| 4a | `landing` | 6 | [SVG](erd-4a-landing.svg) · [HTML](erd-4a-landing.html) · [source](erd-4a-landing.archify.json) |
| 4b | `summary` | 7 | [SVG](erd-4b-summary.svg) · [HTML](erd-4b-summary.html) · [source](erd-4b-summary.archify.json) |

### 1 · Sources, normalization, identity, people, audit
[![ERD 1](erd-1-identity-sources.svg)](erd-1-identity-sources.svg)

### 2 · Catalog, deals, fin
[![ERD 2](erd-2-catalog-deals-fin.svg)](erd-2-catalog-deals-fin.svg)

### 3a · Tickets
[![ERD 3a](erd-3a-tickets.svg)](erd-3a-tickets.svg)

### 3b · Automation, health, journey, risk
[![ERD 3b](erd-3b-alerts-health-journey.svg)](erd-3b-alerts-health-journey.svg)

### 4a · landing
[![ERD 4a](erd-4a-landing.svg)](erd-4a-landing.svg)

### 4b · summary
[![ERD 4b](erd-4b-summary.svg)](erd-4b-summary.svg)
