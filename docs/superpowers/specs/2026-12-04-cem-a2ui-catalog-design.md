# CEM A2UI catalog — design

Date: 2026-12-04 · Status: draft for review, revision 1 ·
Builds on: [CEM hub schema design](2026-11-27-cem-schema-design.md) (revision 10) and the CEM API
(`src/cem/api/v1/`)

## 1. Intent

CEM's schema design leaves the people-facing layer for later: the steward screens, the dashboards and
the cost-entry form (schema design §2 non-goals, §14). This document proposes that layer as an **agent
that answers in interfaces**, using the A2UI protocol (v1.0).

A support engineer, customer success manager, operator, steward or executive asks a question in plain
words: *"Everything we know about Contoso"*, *"Who is due for offboarding?"*, *"Which feeds are late?"*.
The agent answers with CEM cards drawn by the client, not with paragraphs, and the cards carry the
actions that act on the answer: confirm a link, open the source record, record a deal decision.

This document defines the **catalog**: the closed list of components and client functions the agent may
use. It does not define the agent's tools, the renderer code or the app shell; section 9 lists those.

## 2. How the pieces fit

```text
SERVER · CEM agent
  catalog (catalogs/cem/catalog.json) ──► SkillGenerator ──► skills/cem/SKILL.md
  tools (read: core / summary / landing views; write: steward actions)
        │ model writes A2UI Express, filled from tool results
        ▼
  A2UI compiler: checks every message against the catalog, refuses what is not in it
════ A2UI protocol · JSON over SSE ═══════════════════════════════════════════
     ▼ createSurface, updateComponents, updateDataModel     ▲ action (a press)
CLIENT · CEM app
  MessageProcessor applies messages; CEM components draw each surface
  app shell (not A2UI): sign-in, search box, conversation, navigation
```

**The model never writes SQL and never holds rows it was not given.** Tools run fixed, parameterised
queries against the views named in section 5 and return rows; the model places those rows in a
surface's data model and binds components to them. Every write is an action handled by server code,
never by the model.

## 3. Rules the catalog enforces

These come straight from the schema design and are why the catalog is closed.

| Rule (schema design) | How the catalog holds it |
|---|---|
| No ticket, alert or finding content (§2 non-goals) | No component has a description, comment or payload property. Tickets and findings show number, class, status, severity, timestamps and a link out |
| No personal data of customers' people (§2) | No contact, person or user component. Staff names appear only as `decided_by` / `entered_by` / owner team |
| Always link back to the source record (§1) | Every record-level component that has a source link (all but `AlertGap`) takes `sourceUrl` and fires `open_source` |
| Keep each system's own measures (anti-goal) | Ticket and identity components show `sourceStatus` beside `normStatus`; service-target results show `sourceReported` |
| Nothing hidden for lack of a match (anti-goal) | Unmatched identities, unmapped SKUs and products, and unattached deals have their own components; nothing filters them out |
| Audit-mode tickets never counted (§5) | Count components bind to `summary` columns that already exclude them; `TicketRow` shows an "audit mode" badge, never a count |
| Everything is UTC (§5, rev. 4) | `formatTime` and `formatDate` render UTC and say so; no time-zone property exists |
| Money sits apart in `fin` (§4.1) | Money components live in a second catalog, `cem-fin`, that only clients allowed to see `fin` advertise (section 7) |
| Nothing fails silently (anti-goal) | Every summary-backed component takes `asOf` and `stale`; `DataFreshness` is required on any surface built from `summary` (the read-only agent omits `DataFreshness` until it reads `summary.day_state`; its totals say they cover complete days only) |

## 4. Basic components

The A2UI basic set, unchanged: `Text`, `Row`, `Column`, `List`, `Card`, `Tabs`, `Divider`, `Icon`,
`Button`, `TextField`, `CheckBox`, `ChoicePicker`, `DateTimeInput`, `Modal`.

Left out on purpose: `Image`, `Video`, `AudioPlayer` (CEM holds no media), and `Slider` (no CEM input is
a range).

## 5. CEM components

Conventions: **bound** properties take a literal or a data-model path; **static** ones must be literals.
`?` marks optional. Every component also accepts `weight?` and `accessibility?`. "Reads" names the view
or table a tool fills the data from; it is documentation, not a property.

### 5.1 Customers and hierarchy

**`CustomerHeader`** — the top of any customer answer.
`(name, lifecycleStatus, contractStatus?, riskBand?, parentName?, onboardedOn?, offboardedOn?, action?)`
- `lifecycleStatus`: `prospect` · `onboarding` · `active` · `offboarding` · `offboarded`.
- `contractStatus`: `in_term` · `needs_stage_mapping` · `out_of_compliance` · `offboard_due` ·
  `lapsed_no_renewal` · `no_contract`.
- `riskBand`: `low` · `medium` · `high` · `critical`. Omitted while no risk model is active.
- Reads: `core.customer`, `core.v_family_contract_status`, `summary.customer_risk_daily`.

**`HierarchyTree`** — the account family, top customer first.
`(nodes, selectedId?, onSelect (static))`
- `nodes`: list of `{customerId, name, depth, lifecycleStatus, parentOverridden}`.
- `parentOverridden` marks a steward override of the Salesforce parent.
- Reads: `core.v_customer_tree`, `core.customer`.

### 5.2 Identity (goals 1 and 2)

**`IdentityRow`** — one record in one source system and what CEM thinks it belongs to.
`(sourceSystem, entityKind, sourceKey, sourceName?, sourceStatus?, normStatus, isLive, sourceUrl,
matchMethod?, confidence?, lastSeenAt?)`
- `matchMethod`: `shared_key` · `reference` · `name_suggested` · `manual` · `merge`.
- Reads: `core.v_identity_current`, `core.lookup_by_any_id()`.
- The answer to "look up by any ID" is a `List` of these under a `CustomerHeader`.

**`LinkSuggestion`** — one discovery proposal for a steward to decide.
`(sourceSystem, sourceKey, sourceName?, suggestion, suggestedCustomer?, candidateCustomers?,
memberCount, sourceUrl, onConfirm (static), onReject (static), onChoose? (static))`
- `suggestion`: `new` · `link` · `conflict_same_family` · `conflict`.
- `onChoose` is required when `suggestion` is a conflict: the steward picks from `candidateCustomers`.
- Reads: `core.v_link_suggestion`, `core.v_unmatched_identity`.

**`AllocationIssue`** — an identity whose shares are wrong today.
`(sourceSystem, sourceKey, issue, shareTotal?, customerName?, sourceUrl)`
- `issue`: `shares_not_one` · `customer_outside_linked_family`.
- Reads: `core.v_allocation_issue`.

### 5.3 Contracts and offboarding (goal 3)

**`ContractCard`** — one contract: a won base deal with its add-ons and renewal.
`(dealRef, dealType, termStart, termEnd, contractStatus, renewalStage?, offerings?, sourceUrl)`
- `dealRef`: the opportunity's source key. CEM stores no deal name.
- `dealType`: `new` · `renewal` · `expansion` · `amendment` · `other`.
- `termEnd` may be open-ended; the component shows "no end date".
- `offerings`: list of `{offering, family, quantity, unit}`.
- Reads: `core.v_contract`, `core.v_deal_offering`.

**`DealReviewItem`** — a deal the data cannot settle alone.
`(dealRef, reason, offering?, bundleQuantity?, lineQuantity?, sourceUrl, onDecide? (static))`
- `reason`: `bundle_and_lines_differ` · `several_bundles_cover_offering` · `unit_disagreement` ·
  `no_mapping_in_force` · `no_start_date`.
- `onDecide` is required for the three quantity reasons and absent for the other two, which leave the
  list only when the data is fixed. The decision is one of `bundle_only` · `lines_only` · `sum` ·
  `fixed` (with a quantity) · `ignore`.
- Reads: `core.v_deal_review`.

**`UnattachedDeal`** — a won expansion or amendment with no parent deal.
`(dealRef, dealType, closeDate?, sourceUrl)`
- Reads: `core.v_deal_unattached`.

**`OffboardingChecklist`** — for an offboarding or offboarded customer: what is still live, and where.
`(customerName, lifecycleStatus, offboardedOn?, gaps)`
- `gaps`: list of `{gapKind, sourceSystem, reference, detail, sourceUrl}`, where `gapKind` is
  `identity_live` · `sold_line_in_term` · `ticket_open` · `automation_rule_active` ·
  `child_customer_active`.
- An empty `gaps` list draws "deactivated everywhere CEM can see", with the `asOf` time.
- Reads: `core.v_offboarding_gap`; the "due" list reads `core.v_offboarding_due`.

### 5.4 Tickets and service targets (goal 4)

**`TicketRow`** — one effective ticket, normalised, with the source's own words beside it.
`(sourceSystem, number, normClass, normStatus, sourceStatus?, normSeverity, sourceSeverity?, origin,
openedAt, isOpen, isAuditMode, timeWorked?, slaResults?, sourceUrl)`
- `slaResults`: list of `{policy, met, elapsedSeconds, sourceReported}`; `met` may be null while the
  clock runs.
- No subject, description or comments: by rule 1 in section 3.
- Reads: `core.v_ticket_effective`, `core.v_ticket_sla_effective`.

**`TicketTrend`** — daily counts for a customer, offering or system.
`(series, metric (static), asOf, stale?)`
- `metric`: `opened` · `backlog` · `sla_met_rate` · `mean_resolve` · `reopened`.
- `series`: list of `{date, value, sourceSystem?}`. Legacy and new systems are separate series, so a
  migration is visible rather than blended.
- Reads: `summary.v_ticket_daily_customer`, `summary.v_ticket_daily_allocated`.

**`HealthFindingRow`** — one health finding and the ticket handling it, if any.
`(findingType, normSeverity, normStatus, detectedAt, resolvedAt?, ticketNumber?, offering?, sourceUrl)`
- Reads: `core.v_health_finding_effective`.

### 5.5 Alert automation (goal 5)

**`AutomationFunnel`** — what happened to alerts over a period.
`(received, routedToCustomer, excludedByRule, closedByAutomation, handedToPerson, pending, asOf, stale?)`
- The headline is `untouchedShare(...)` (section 6): the share that never reached a person.
- Reads: `summary.v_alert_daily_customer`, `summary.v_alert_daily_allocated`.

**`AlertGap`** — an alert that should have a ticket and has none.
`(sourceSystem, sourceKey, receivedAt, handedToPersonAt)`
- No `sourceUrl`: alerts carry none in CEM. The source key is shown for lookup.
- Reads: `core.v_alert_missing_ticket`.

### 5.6 Sold versus observed (goals 6 and 8)

**`OverageCard`** — one offering where observed exceeds sold.
`(customerName, offering, family, unit, sold, observed, asOf, onSendToSales (static))`
- `overage` is not a property: the client computes it with `overageOf(sold, observed)` so it cannot
  disagree with the numbers shown.
- Reads: `summary.v_current_overage`.

**`UnmappedItem`** — a SKU or product name CEM cannot place.
`(kind, sourceSystem, value, name?, isBundle?, soldLineCount?, firstSeenAt, onMap (static))`
- `kind`: `sku` · `product`.
- Reads: `core.v_unmapped_sku`, `core.v_unmapped_product`.

### 5.7 Risk and journey (goal 10)

**`RiskScore`** — `(score, band, drivers, modelName, asOf)`
- `drivers`: list of `{signal, value, points}`, as stored in `customer_risk_daily.drivers`.
- Placeholder until the owner defines the scoring method (schema design §14); the agent is told not to
  draw it while no risk model is active.

**`JourneyTimeline`** — `(events)`, each `{occurredAt, eventType, sourceSystem, offering?, sourceUrl?}`.
- Reads: `core.journey_event`.

### 5.8 Operations

**`FeedHealthRow`** — one expected feed.
`(sourceSystem, entity, health, healthReason?, lastSuccessAt?, overdueBy?, consecutiveFailures,
rejectRatio24h?, openRejectedRows, ownerTeam?)`
- `health`: `healthy` · `degraded` · `late` · `stuck` · `failing` · `never_loaded` · `paused` · `retired`.
- No `last_error` text: errors can quote source payloads.
- Reads: `landing.v_feed_health`, `landing.v_late_feed`.

**`DataFreshness`** — a one-line footer: "Summaries complete to `asOf`", or which days are missing or
waiting on a rebuild. `(asOf, missingDays?, pendingRebuilds?)`
- Reads: `summary.day_state`, `summary.v_missing_day`, `summary.v_rebuild_pending`.

**`StatTile`** — one number with a label and an optional change. `(label, value, delta?, asOf?)`

## 6. Client functions

They run in the client, so a value follows its inputs without a turn to the agent.

| Function | Returns | Notes |
|---|---|---|
| A2UI basic: `formatString`, `formatNumber`, `pluralize`, `equals`, `and`, `or`, `not`, `length`, `required`, `regex`, `openUrl` | — | Unchanged. `email` and `formatCurrency` are left out of `cem`; `formatCurrency` is in `cem-fin` |
| `formatDate(value, style?)` | string | UTC, labelled UTC |
| `formatTime(value)` | string | UTC, labelled UTC |
| `formatDuration(seconds)` | string | `2h 14m`; for time worked and service-target elapsed time |
| `since(timestamp)` | string | "3h ago"; for last success, last seen |
| `overageOf(sold, observed)` | number | `max(observed − sold, 0)`; null if either is null, as in `customer_offering_daily` |
| `pctOf(part, whole)` | number | null when `whole` is 0 |
| `untouchedShare(closedByAutomation, excludedByRule, received)` | number | Share of alerts that never reached a person |
| `slaRate(met, missed)` | number | null when both are 0 |

## 7. Two catalogs

`fin` is a separate schema so access to money can be restricted in one step (schema design §4.1). The
catalog follows the same line:

- **`cem`** — everything in sections 4 to 6.
- **`cem-fin`** — `cem` plus `CostEntryForm`, `MarginBreakdown` (once the margin layer exists) and
  `formatCurrency`. A client advertises `cem-fin` in its renderer capabilities only for a signed-in
  person allowed to read `fin`. The server picks the catalog from what the client advertises **and**
  from the person's access, so a client cannot unlock money by advertising it.

**`CostEntryForm`** — `(categories, customers?, offerings?, teams?, onSubmit (static))`
- Writes `fin.cost_entry`. The form generates `submission_id` once per form, so a double submit is
  refused by the database.
- A correction is a new entry that supersedes the old one, never an edit.

## 8. Actions

Every press is an A2UI action. Server code, not the model, performs the write, in one transaction that
first runs `set_config('cem.actor', <actor>, true)`, because the pooler works per transaction
(schema design §3). The actor follows the API's existing rule (`src/cem/audit_actor.py`): `<app>/<person>`,
here `agent/<signed-in person>`, never the model and never clipped.

| Action | From | What the server does |
|---|---|---|
| `open_source` | every record component | Nothing server-side; the client opens `sourceUrl` |
| `select_customer` | `HierarchyTree`, `IdentityRow` | Next turn focuses on that customer |
| `confirm_link` / `reject_link` | `LinkSuggestion` | Writes `core.identity_link` with `decided_by`, `decided_at` |
| `choose_customer` | `LinkSuggestion` (conflict) | Confirms the link to the chosen customer |
| `decide_deal` | `DealReviewItem` | Writes `core.deal_offering_override` (mode, fixed quantity, `decided_by`) |
| `map_item` | `UnmappedItem` | Writes `core.sku_offering_map`, or sets the offering on the `core.product_map` row |
| `send_to_sales` | `OverageCard` | Hands the overage to sales (channel to be decided, section 10) |
| `submit_cost` | `CostEntryForm` | Inserts into `fin.cost_entry` |

Steward edits to a customer carry `core.customer.version` in the action and fail on a stale version, so
two stewards cannot silently overwrite each other. Merges go through `core.merge_customer()` only.

## 9. What else is needed (not in this document)

- **Tools** — thin wrappers over the CEM API, not new database access. Two exist today: customer lookup
  (`GET /api/v1/customers/lookup`, behind `IdentityRow`) and feed health (`GET /api/v1/feeds/health`,
  `GET /api/v1/feeds/late`, behind `FeedHealthRow`). The other read endpoints and the steward write
  endpoints behind section 8 are new API work, each a read-only or audited endpoint like those.
- **Skills** — generated from the catalog with the A2UI agent SDK's `SkillGenerator`; never written by
  hand, so the model is taught exactly what the compiler accepts.
- **Renderer** — the CEM components for the chosen client framework.
- **App shell** — sign-in, the search box (backed by the lookup endpoint), the conversation.

## 10. Open questions

1. Which client framework: web only to start, or web and mobile?
2. Where does `send_to_sales` go: a Salesforce task, a queue, a message?
3. Is `decide_deal` a steward-only action, and who are the stewards?
4. Should `RiskScore` be hidden entirely, not just from the agent, until a model is active?
5. CEM stores no deal name, so deals show as their source key. Is that enough for stewards, or should
   the loader keep the opportunity name (it can contain a customer person's name)?
