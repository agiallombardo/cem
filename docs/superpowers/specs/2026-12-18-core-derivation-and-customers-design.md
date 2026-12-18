# From landed records to Cube: core records, ticket totals and customers

Status: draft for owner approval (2026-12-18).

## Intent

The two dlt feeds (`salesforce/account`, `servicenow/ticket`) land in `landing` and stop there. Cube reads
`summary.ticket_daily`, which nothing builds, and no code creates a customer. The goal is for Cube to show real
ticket numbers, by day, type, severity and customer, with customer matches a custodian can correct by hand.

Source IDs match either exactly, followed transitively through the references sources hold to each other, or
fuzzily by name. A custodian may need to match and merge by hand.

## Goals

1. Landed records become `core.source_identity` and `core.ticket` rows.
2. `summary.ticket_daily` and `summary.day_state` are built and kept current.
3. Salesforce accounts become customers; other systems' records are matched to them.
4. A custodian lists, confirms, rejects, links, moves, unlinks, creates and merges through the API and CLI.

## Non-goals

- No review screen. It can follow as its own design.
- No alert, sold-versus-observed or risk totals. No SLA results, reopen counts or product-to-offering mapping: no
  feed supplies them, so those columns stay 0 or NULL.
- No Cube model changes. Customers appear as `customer_id`; showing names is a follow-up.
- Fuzzy matches are never confirmed automatically.

## Approaches

1. **Passes in the worker, chosen.** Loading is unchanged. SQL steps in the worker derive core, totals and
   suggestions from the database. Re-runnable after a mapping change without pulling from a source.
2. **Write core during each load.** Fresher, but ties mapping to extraction, and re-mapping needs a second path.
3. **An external transform tool (dbt).** A new dependency that fits the rebuild queue and its triggers poorly.

The passes do not use the feed job queue: `landing.ingest_job` requires a registered feed, and fake feeds would
show up in feed health. They use their own state row per step.

## The pass

The worker runs one pass every `CEM_DERIVE_INTERVAL_S` seconds (default 60; 0 turns it off). `cem derive run` runs
one pass by hand. Steps, in order:

1. accounts, 2. companies, 3. tickets, 4. matching, 5. daily totals.

Each step locks its row in `core.derive_state` with `FOR UPDATE SKIP LOCKED` (no advisory locks: the pooler), so
two workers never run the same step. It works in bounded batches, one transaction per batch, with
`cem.actor = 'system/derive'`. A failed step records a value-free error and is retried on the next pass; later
steps still run. A step whose feed is not registered does nothing. `cem derive status` shows each step's last
success and error.

**What has changed.** `core.derived_record (source_system_id, entity, source_key, payload_hash)` stores the hash
last derived. A step takes the keys whose hash in `landing.source_record_current` differs or is missing, and reads
the newest `landing.source_record` of each. This survives out-of-order commits and reruns.
`cem derive rerun <source> <entity>` clears the hashes (the rows, and the customer each account created, are kept). A newer `core.code_map.updated_at` for a source clears its
ticket hashes too; a deleted mapping row needs the command.

A record that cannot be applied (constraint refused) goes to `landing.rejected_row` with a value-free reason, inside
a savepoint, and its hash is stored so it is retried only when it changes.

A record the source deleted gets `source_deleted_at`; its other columns are kept.

## Core records

**Accounts.** One `core.source_identity` (`entity_kind = 'account'`) per account: name, parent key.

**Companies (new feed).** Registered like the other two (`docs/ingestion-dlt.md` gets the SQL). `servicenow/company`, `full_compare`, from table `core_company`: `source_key` (sys_id),
`source_name`, `source_updated_at`, and optionally `salesforce_account_id`. The ServiceNow field holding it differs
per instance, so its name is the setting `sources.servicenow.company_salesforce_id_field`; unset means no such
field. The value is normalised to 18 characters; an invalid one is dropped and the company still loads. Becomes a
`source_identity` of kind `organization`, plus a `core.identity_xref` to the Salesforce account when the ID is
present. `ref_identity_id` is filled once that account exists.

**Tickets.** One `core.ticket` per record, upserted on `(source_system_id, source_key)`, written only when it
differs. Status, severity, priority and class go through `core.code_map`; unmapped values become `unknown` (class:
`other`), and `unknown` status counts as open. A missing `opened_at` takes the time first seen, with
`opened_at_is_estimated`. The company key points at the organization identity; an unseen company gets an identity
with no name, filled when the company loads. A company key that is absent leaves the ticket unmatched.

## Customers and matching

**Salesforce accounts.** An account identity with no link history gets a new `core.customer` and a confirmed link
(`reference`, decided by `system/derive`). `core.derived_record` remembers which customer the account created. While
that customer is not merged away, its name and Salesforce parent follow the account. A parent that arrives after its
child is filled on a later pass. A hierarchy the database refuses (a loop, too deep) is rejected for that account
only. A deleted account does not offboard its customer: that is a person's call.

**Automatic links.** An identity with no link history is linked without review when exactly one Salesforce account
customer is reached in one step: its own Salesforce ID field, or a declared `core.shared_key_rule`.

**Proposals.** These are written as `proposed` links for the custodian:

- chains of two or more references, from `core.v_link_suggestion` (`reference`, confidence 0.9);
- a reference that now points at a different customer than the identity's current link;
- fuzzy names: an identity with no reference and no link history against `core.customer.display_name` with
  `pg_trgm` similarity of at least `CEM_MATCH_MIN_SIMILARITY` (default 0.5), best three (`name_suggested`,
  confidence = similarity).

`conflict` groups from the view are listed for the custodian and never written.

**The custodian wins.** An identity with any link row (confirmed, ended or rejected) is never linked automatically
again. A rejected pair is never proposed again.

## Custodian actions

All writes need an `operate` key and `X-CEM-Actor`, recorded as `decided_by`. Each has a `cem match ...` command.

| Action | API | What it does |
|---|---|---|
| Queue | `GET /api/v1/matching/queue` | Proposals, unmatched identities and conflicts, paged |
| Confirm, reject | `POST /api/v1/matching/proposals/{id}/confirm`, `/reject` | Confirm ends any current link first |
| Link or move | `POST /api/v1/matching/identities/{id}/link` | Ends the current link, adds a confirmed `manual` one |
| Unlink | `POST /api/v1/matching/identities/{id}/unlink` | Ends the current link |
| Create | `POST /api/v1/customers` | A customer with a name, for records that match none |
| Merge | `POST /api/v1/customers/{public_id}/merge` | `core.merge_customer` |

Customers are addressed by `public_id`. Links are never deleted.

**Unlink does not remove past activity.** Existing rule: reports use an identity's current customer, or its last
one. To correct a wrong match, **move** it (or create the right customer and move it there). Unlink is for a
relationship that ended.

**Merge** follows the existing procedure. Its parent override gives way when Salesforce next changes the parent.

## Daily totals

The step claims only the ticket scopes of `summary.rebuild_queue` (`ticket_day`, `ticket_noid_day`,
`ticket_all_day`). It does not call `summary.claim_rebuild()`, which would also consume alert and sold-line requests
that no job handles yet. In the claiming transaction it records the earliest affected day in `core.derive_state`, so
a failure cannot lose a request.

It then builds, one transaction per day: every day from the earliest affected day, and every day not yet marked
`complete`, from the first ticket's opened day to yesterday (UTC), oldest first, at most 100 days per pass. Today is
not built. A day with no tickets is still marked complete.

Rows come from `core.v_ticket_effective` (live tickets, migration chains resolved), grouped by source system,
identity, offering, class and severity:

| Column | Definition for day D |
|---|---|
| `opened_count`, `top_level_opened_count` | effective opened time on D; top level excludes children |
| `resolved_count`, `closed_count` | `resolved_at`, `closed_at` on D |
| `open_backlog_count` | opened by the end of D and neither resolved nor closed by then; cancelled tickets are never counted |
| `sum_ack_seconds`, `sum_first_response_seconds`, `sum_resolve_seconds` | from effective open to that time, for tickets reaching it on D; 0 if the source has none |
| `sum_time_worked_seconds` | chain time worked of tickets resolved on D |
| `audit_mode_opened_count` | from `core.v_ticket_audit_mode` |
| `reopened_count`, `sla_met_count`, `sla_missed_count` | 0 (no source yet) |

A ticket with a closed or cancelled status but no time for it leaves the backlog from the day it was opened.

**Backlog is a snapshot and is not restated.** Rebuilding a day already complete keeps its stored
`open_backlog_count` values. The first build of a past day computes them from ticket times.

## Schema change (migration 0010)

`core.derive_state` (step, last success, last error, dirty-from day) and `core.derived_record` (key, payload hash,
created customer). Nothing existing is altered. The schema atlas is updated with it.

## Build order

Three plans, each shippable:

1. Migration, the pass, accounts, companies (new feed), tickets.
2. Daily totals. Cube shows ticket numbers, without customers.
3. Customers, matching and custodian actions.

## Testing

Field mapping, code mapping, day selection and matching decisions are unit tested. Everything that depends on the
schema's triggers (upserts, rebuild queue, link guards, merge, totals) needs a Postgres test run. A part is not
called working until those tests have run; there is no Postgres on the development machine today.

## Left to the builder

Batch sizes, module layout, SQL shape, CLI output, pagination (follow the existing API).
