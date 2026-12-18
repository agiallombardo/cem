# From landed records to Cube: core records, ticket totals and customers

Status: approved by the owner (2026-12-18). Building is on hold: no mapping and no schema change until
the owner lifts it. This replaces the version approved earlier the same day, which was tied to Salesforce and
ServiceNow.

## Intent

CEM is a framework. An adopter brings their own source systems, field names and value codes; CEM turns what lands
in `landing` into core records, daily ticket totals and customers without knowing which products those are.
Salesforce and ServiceNow are the example connectors shipped with it.

Source IDs match either exactly, followed transitively through the references sources hold to each other, or
fuzzily by name. A data custodian may need to match and merge by hand.

## Goals

1. Any feed that declares a role has its landed records become `core.source_identity` or `core.ticket` rows.
2. `summary.ticket_daily` and `summary.day_state` are built and kept current.
3. Accounts from the adopter's chosen customer master become customers; other records are matched to them.
4. A custodian lists, confirms, rejects, links, moves, unlinks, creates and merges through the API and CLI.
5. Adding a source means writing a connector and configuring it. Core code does not change.

## Non-goals and anti-goals

- No review screen.
- No alert, sold-versus-observed or risk totals, SLA results, reopen counts or product mapping.
- No Cube model changes. Customers appear as `customer_id`.
- Fuzzy matches are never confirmed automatically.
- No mapping language or expression engine. A connector that needs to compute a value does it in code.
- Failure even if it works: a source code, a table name or a value code of one installation written into the
  derivation.

## Approaches

How an adopter describes a source:

1. **The connector declares, the adopter configures. Proposed.** Each connector (today's `@register` loader) states
   the role of its feed and emits the field names that role defines. Settings give what differs per installation.
   Uses the plugin seam CEM already has; no new format.
2. **A declaration file** listing every feed, its role and field map. No Python for a simple source, but it becomes a
   second mapping system beside the connectors, and extraction would still need code.
3. **Declarations as database rows.** Editable at run time, but needs new tables and an editing surface, and a bad
   row changes core data with no deploy or review.

How records are derived is unchanged: timed passes in the worker over what has landed, so a mapping change is
re-applied without pulling from a source. Writing core during each load, or an external transform tool, were
rejected. The passes do not use the feed job queue, which only accepts registered feeds.

## Roles

A connector may set `role`. A feed with no role is landed and left alone. Each role is a fixed list of field names;
the source key is the landed record's key, and every field is optional.

| Role | Fields a connector emits | Becomes |
|---|---|---|
| `account` | `source_name`, `source_parent_key` | identity of kind `account` |
| `organization` | `source_name`, `reference_key` | identity of kind `organization`, and a reference to the master |
| `ticket` | `source_number`, `source_class`, `source_status`, `source_severity`, `source_priority`, `source_company_key`, `opened_at`, `resolved_at`, `closed_at`, `acknowledged_at`, `first_response_at`, `time_worked_seconds` | ticket |

Every role also takes `source_updated_at`. These are the names already stored in `landing`. `reference_key` is "this record names that account in the customer master".
Class, status, severity and priority are the source's own values, verbatim.

## What the adopter configures

| What | Where |
|---|---|
| Source systems and feeds | rows in `core.source_system` and `landing.feed`, as now |
| Connector specifics: URL, table, which source field fills each name above | dlt configuration, `sources.<source>` |
| Value codes | rows in `core.code_map`; CEM ships none, unmapped values are `unknown` |
| Customer master | `CEM_CUSTOMER_MASTER`, a source system code; unset means no automatic customers or links |
| Systems sharing an ID | rows in `core.shared_key_rule`, as now |

The shipped connectors keep their current fields as defaults, so an installation that configures nothing extra
behaves as today. A configured field name is checked against a strict pattern, and the allow-list rule stays: no
free text and no personal data.

## The pass

One pass every `CEM_DERIVE_INTERVAL_S` seconds (default 60; 0 turns it off); `cem derive run` runs one by hand.
Steps: `account` feeds, then `organization`, then `ticket`, then matching, then totals. Each feed with a role is its
own step, named `<source>/<entity>`, with its own state row, so a new connector needs no new code here.

Each step locks its `core.derive_state` row (`FOR UPDATE SKIP LOCKED`, no advisory locks), works in bounded batches,
runs as `system/derive`, records a value-free error and lets later steps run. A step whose feed is not registered
does nothing. `cem derive status` shows each step.

`core.derived_record (source_system_id, entity, source_key, payload_hash)` stores the hash last derived; a step
takes keys whose hash in `landing.source_record_current` differs or is missing. `cem derive rerun` clears them, and
so does a newer `core.code_map.updated_at` for a ticket source. A refused record goes to `landing.rejected_row` with
a value-free reason and is retried only when it changes. A record deleted at the source gets `source_deleted_at`.

## Core records

Identities are upserted on `(source_system_id, entity_kind, source_key)`. A `reference_key` becomes a
`core.identity_xref` to the master; `ref_identity_id` is filled once that account exists.

Tickets are upserted on `(source_system_id, source_key)`, written only when they differ. A missing `opened_at` takes
the time first seen, flagged as estimated. An organization not yet loaded gets an identity with no name.

## Customers and matching

An account identity of the customer master with no link history gets a new `core.customer` and a confirmed link.
While that customer is not merged away, its name and parent follow the account. A refused hierarchy is rejected for
that account only. A deleted account does not offboard its customer.

An identity with no link history is linked without review when exactly one master customer is reached in one step: a
reference, or a declared shared key. Chains of two or more references, a reference that now points elsewhere, and
fuzzy names (`pg_trgm` at least `CEM_MATCH_MIN_SIMILARITY`, default 0.5, best three) are proposals. Conflicts are
listed, never written. The custodian wins: an identity with any link row is never linked automatically again.

## Custodian actions

All writes need an `operate` key and `X-CEM-Actor`. Each has a `cem match ...` command.

| Action | API |
|---|---|
| Queue of proposals, unmatched and conflicts | `GET /api/v1/matching/queue` |
| Confirm, reject | `POST /api/v1/matching/proposals/{id}/confirm`, `/reject` |
| Link or move, unlink | `POST /api/v1/matching/identities/{id}/link`, `/unlink` |
| Create, merge | `POST /api/v1/customers`, `/customers/{public_id}/merge` |

Links are never deleted. Unlink does not remove past activity: a wrong match is corrected by moving it.

## Daily totals

The step claims only the ticket scopes of `summary.rebuild_queue`, not `summary.claim_rebuild()`, and records the
earliest affected day. It builds one transaction per day, oldest first, to yesterday (UTC), at most 100 days per
pass, from `core.v_ticket_effective`, by source system, identity, offering, class and severity.

Counts of opened, resolved and closed are by day of that time. Open backlog is opened by the end of the day and not
resolved or closed, cancelled never counted, and is not restated once a day is complete. Acknowledge, first response
and resolve sums run from effective open, 0 where a source has no such time. Reopen and SLA columns stay 0.

## Schema

`core.derive_state` and `core.derived_record`, nothing existing altered. On hold.

## Known limits

The existing schema treats a source system named `salesforce` specially: it compares that system's IDs in their
18-character form. Another master's IDs are compared as ordinary keys. Removing the special case needs a schema
change and its own design.

## Build order

1. Derive tables, the pass, roles, identities and tickets; the example connectors declare roles.
2. Daily totals.
3. Customers, matching and custodian actions.

## Testing

Role contracts, code mapping, day selection and matching decisions are unit tested, including a made-up connector
with other names than the shipped ones, to prove no step depends on them. Triggers, upserts, merge and totals need
a Postgres run; there is none on the development machine today.

## Left to the builder

Batch sizes, module layout, SQL shape, how a connector maps configured source fields, CLI output, pagination.
