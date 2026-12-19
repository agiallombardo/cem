# Daily rollups, Cube examples and the read-only CEM agent

Date: 2026-12-18 · Status: approved in conversation by the owner ("do this but as simple and vanilla as
possible"; "build examples"; "do it"). Steward writes are out ("not yet").

Three pieces, one rule between them: **records come from the API, totals come from Cube, and Cube reads only
`summary`.** Nothing here adds or alters a table.

## 1. Daily rollups (`cem summary rollup`)

Fills `summary.ticket_daily`, `summary.alert_daily` and `summary.alert_step_daily`, and marks each built day
complete in `summary.day_state`. `customer_offering_daily` and `customer_risk_daily` stay unbuilt (sold vs
observed and risk are later work).

**Shape.** Plain SQL in one Python module, one statement set per table. A day is built in one transaction:
delete that day's rows, `INSERT … SELECT … GROUP BY` from the views that already decide what counts, upsert
`day_state` to `complete`. Readers see the old day or the new day, never half of one. A transaction-level
advisory lock per (table, day) makes two runners serialize instead of colliding.

**Which days, per table, at most `CEM_ROLLUP_MAX_DAYS` (100) a pass, never today (UTC):**

1. every day from the table's start to yesterday that is not `complete` (gaps and never-built days);
2. every day from the earliest `from_day` of the table's unprocessed `*_all_day` queue rows (NULL = from the start);
3. the last `CEM_ROLLUP_LOOKBACK_DAYS` (3) days, for late-arriving records the triggers do not queue.

When more are wanted than the cap, the priority is: the last-days window (and yesterday), then the never-built
gap days, then the `*_all_day` rebuilds oldest first, so old queue rows cannot starve the newest days. The
continuation row starts at the oldest day left out. These are full days: every identity.

**Identity rebuilds (targets).** A `ticket_day` / `alert_day` row names one identity and a `*_noid_day` row means the
records naming none; the triggers already queue every identity a change touches (old, new, chain). They are not
widened to full days. Per target (one identity, or the no-identity target) the pass rebuilds that target's rows
only, from its earliest `from_day` (NULL = start, clamped up to the start) to yesterday, less the days that are not
complete (gaps, built in full) and the days of this pass's full plan. A target-day is one transaction under the
same advisory lock as the full day: delete `activity_date = day AND source_identity_id = :sid` (`IS NULL` for the
no-identity target), insert with the same predicate written into the SQL text (so the planner reaches
`ticket_identity_opened_idx` through `v_ticket_effective` instead of reading every ticket), `day_state` untouched.
Targets run oldest waiting row first, at most `CEM_ROLLUP_MAX_TARGET_DAYS` (2000) target-days a pass. A target the
budget runs out in builds its oldest days, is marked processed and queues one `rollup_cap_continuation` row
(same scope and identity) from the first day left out; it joins the back of the line, so new old rows of a busy
identity cannot starve another target, and targets not reached keep their rows untouched. Only a target that
alone exceeds the budget is split; once other target work ran, a target that does not fit the rest is not started
(first next pass), so a churning large target does not rebuild its first days forever. Crossover: a day wanted by at
least `CEM_ROLLUP_TARGET_CROSSOVER` (50, at least 2) targets is built in full, within the room `CEM_ROLLUP_MAX_DAYS`
leaves, and dropped from every target (a bulk change over 2000 identities costs its days, not 2000 times its days).
A full day that fails (see the README, "Daily rollups") waits for a retry in `summary.day_state` (a never-built day as `building`; a complete one stays `complete`, so Cube keeps its earlier, possibly stale, totals until a retry succeeds, and loses its `completed_at`). The rules of a table's pass: fresh (not waiting) days are planned within `CEM_ROLLUP_MAX_DAYS` and waiting days take the room that is left, rotated each pass; the order is fresh days newest first (each given a `building` row first if it has none), promoted days, identity targets, waiting days; two failed day builds in a row end the day builds; two failed builds at the start of a pass (nothing built) stop the pass (`rollup_pass_stopped`); every day planned and not built waits; the `*_all_day` rows are claimed and the cap continuation queued on every pass; no day is promoted after a stop. Finished targets are claimed in one statement; a target that fails is logged (`rollup_target_failed`), its rows are claimed and one continuation from its failing day is queued (it goes to the back of the line, even if it built nothing; see the README), the others run, and the table fails the pass at the end. Back-dated rows of any
scope still lower the start, so a back-dated record becomes a gap and is built in full.

The start is `CEM_ROLLUP_START_DATE` when set (recommended in production), else the earliest day already in
`summary.day_state` for the table (and any older queued `from_day`), else the first ticket open / alert receipt
day (a scan of the table, once per pass, shared by the two alert tables).

**Queue.** The pass reads the unprocessed `summary.rebuild_queue` rows of its own scopes
(`ticket_day`, `ticket_noid_day`, `ticket_all_day` → `ticket_daily`; `alert_day`, `alert_noid_day`,
`alert_all_day` → `alert_daily`), rebuilds full days for `*_all_day` rows and per-identity days for the rest (see Identity rebuilds), then marks
exactly the row ids it read as processed once their work is built. A crash leaves them unprocessed and the next pass redoes the work.
When the cap stops a pass before yesterday, the same transaction that marks the rows inserts one
`<entity>_all_day` row from the first unbuilt day, so progress is kept. `identity`, `customer` and
`all_sold` rows are left for the sold-vs-observed job.

**What each table counts.** Ticket rows come from `core.v_ticket_effective` (migrated chains once, audit mode
and cut-over shadows out), grouped by source system, identity, offering, class and severity:

| Column | Rule |
|---|---|
| `opened_count`, `top_level_opened_count` | `effective_opened_at` on the day (top level: `is_top_level`) |
| `resolved_count`, `closed_count` | `resolved_at` / `closed_at` on the day |
| `open_backlog_count` | opened before the end of the day and not ended before it. Ended = `resolved_at` or `closed_at` before the day's end, whatever the status (a cancelled ticket with a `closed_at` counts until then). A ticket whose status is not open (`core.norm_status.is_open`) with neither timestamp has no usable end time and is in no day's backlog. `updated_at` is not an end time (it moves on every re-pull). Computed from timestamps, so a rebuild gives the same answer unless the records changed (a status change queues its rebuild from the ticket's first day when it flips the counted state, `is_open` or a `resolved_at` or `closed_at` before and after, and only today or its resolved or closed day otherwise, migration b0003) |
| `sum_ack_seconds`, `sum_first_response_seconds` | on the day of the acknowledgement / first response, from `effective_opened_at`, never negative |
| `sum_resolve_seconds`, `sum_time_worked_seconds` | on the resolve day; time worked is `chain_time_worked_seconds` |
| `audit_mode_opened_count` | `core.v_ticket_audit_mode` opened on the day; in no other count |
| `reopened_count`, `sla_met_count`, `sla_missed_count` | 0 (no source yet) |

Alert rows come from `core.v_alert_effective` received on the day (a time range on every query, so one
partition is read), grouped by source system, identity, offering and severity: received, the five
disposition counts as they stand when the day is built, and the sum of `disposition_at − received_at` in ms.
Steps come from `core.alert_step` by `alert_received_at` day (all alerts: the platform's own work), grouped
by system, kind, job, rule and outcome: count, sum and max duration.

A group with nothing in any column is not written. A missing day is still not a zero day: Cube shows only
`complete` days.

**Running it.** `cem summary rollup` runs one pass; `--loop` repeats every `CEM_ROLLUP_INTERVAL_S` (3600).
`scripts/run/rollup.sh` starts the loop. Each pass logs one line per table (days built, rows written,
queue rows claimed, duration). A table that fails is logged (`rollup_table_failed`, class name only) and the
other tables still run (one `rollup_pass_failed` event per pass); the loop carries on to the next pass and a
one-shot run exits 3 when every failure is the database being unavailable, else 1. After a capped pass in which
a capped table made progress the loop waits at most 60 s instead of the full interval. Capped: the cap left fresh days out (first_cut) or the room left
waiting days out (waiting_left, which also counts the days a day stop left untried, promoted days included). Progress: no earlier capped pass, first_cut later or gone, or fewer gaps_left + waiting_left + days that failed this pass. A pass that stopped never counts
as progress (identity-target progress included). After a day stop (`days_stopped`: the pass's day builds ended early, two failed day builds in a row or the pass stopped; untried days wait), unless stopped, the cut counts as progress only on first sight, or when days outside the lookback tier were built (`backlog_built`, logged: fresh days older than the lookback window, promoted days, and waiting days of any date) and first_cut is later or gone or fewer days are left out; identity-target progress still counts. A capped table that stands still gets the full interval and a `rollup_not_converging` warning from
the third pass; waiting days that keep failing lead to the full interval and `rollup_not_converging` only while the table is capped (days left out); a table whose failing waiting days all fit in the room is not capped (unless a day stop left days untried) and gets no warning. Identity targets count as progress when a target finished, fewer are left, or days were built and the
line moved (the oldest waiting queue row is later or gone, or the split target's continuation starts later): the count of
targets alone cannot tell, since one oversized target, or five of them taking turns, keep it flat while every pass builds a full budget. `CEM_ROLLUP_MAX_DAYS` must exceed `CEM_ROLLUP_LOOKBACK_DAYS` + 1.

**Known limits.** A disposition that lands more than the lookback after receipt is not reflected until that
day is rebuilt. Full ticket days read the whole effective view (about 2 s at 2 million tickets), so a 100-day
backfill is minutes, not seconds; an identity rebuild reads that identity's tickets only.

## 2. Cube examples (`cube/examples/`)

One JSON file per question: `{"title", "question", "params", "query"}`, where `query` is a Cube REST query
and `"$name"` strings are parameters. They cover ticket trends, current backlog, mean resolve time,
the alert automation funnel, contract status, current overage (always sliced by unit) and feed health.
`cube/examples/README.md` shows each through the REST API (curl) and the SQL API. An offline test checks
every member exists, every time dimension has a range, overage always has `unit_code`, and backlog is
never summed across days.

The agent's totals tools are these files: one source for every number. `current_overage_by_offering` is not offered (`NOT_OFFERED` in `tools.py`): it reads `summary.v_current_overage`, built from `customer_offering_daily`, which no job builds, so it would always answer "nothing is over". The file stays for Cube; the tool and its renderer return when the table is built.

## 3. The read-only agent (`cem.agent`)

**Tools.** Records: thin HTTP calls to the CEM API with the agent's own `read` key
(`CEM_AGENT_API_URL`, `CEM_AGENT_API_KEY`). Totals: the Cube examples sent to Cube's REST API with a
short-lived HS256 token signed with `CEM_CUBE_API_SECRET` (`CEM_CUBE_API_URL`). The model never writes SQL or
Cube queries; it picks a tool and fills typed parameters.

New read endpoints the record tools need, over views that exist (no schema change):

| Endpoint | Reads |
|---|---|
| `GET /api/v1/customers/{customer_id}/tickets` (keyset paged) | `core.v_ticket_effective` for the customer's identities, per identity: unchained tickets by `ticket_identity_opened_idx`, chained ones by `ticket_chain_identity_idx` (b0003), each skipping rows the view hides by cheap tests before the view is probed |
| `GET /api/v1/customers/{customer_id}/contracts` | `core.v_contract` |
| `GET /api/v1/customers/{customer_id}/offboarding-gaps` | `core.v_offboarding_gap` |
| `GET /api/v1/offboarding/due` | `core.v_offboarding_due` |

**Loop.** OpenRouter chat with function tools (the provider this repo already uses), at most 6 tool rounds, at most `CEM_AGENT_MAX_TOOL_CALLS` (12) tool calls, `max_tokens`
`CEM_AGENT_MAX_TOKENS` (1500) per model call, and an overall deadline `CEM_AGENT_TIMEOUT_S` (90) after which the
route answers `502 agent_upstream_error`. At most `CEM_AGENT_MAX_CONCURRENCY` (4) asks run at once per process; another is refused at once with `503 agent_busy`. Cube "Continue wait" retries are also bounded to 30 s in total.
The model's final answer is a short text plus which tool results to show.

**Output.** Server code, not the model, turns each chosen tool result into A2UI messages
(`createSurface`, `updateComponents`, `updateDataModel`) using catalog components from the catalog design:
`IdentityRow`, `TicketRow`, `ContractCard`, `OffboardingChecklist`, `FeedHealthRow`, `TicketTrend`,
`AutomationFunnel`, `OverageCard`, `StatTile`, `DataFreshness`. Every emitted component is checked against
that closed list. None of the renderers emits `DataFreshness` or an `asOf` property yet: the catalog defines them as "complete to asOf", which needs `summary.day_state` (not read yet), and a request time would claim completeness to now. They are emitted once the agent reads `day_state`. No action that writes is emitted (`OverageCard` has no send-to-sales).

**Entry points.** `POST /api/v1/agent/ask` (read key) returns `{"text", "messages"}`; `cem agent ask "…"`
prints the same JSON. No renderer or app shell (the client framework is still an open question).
