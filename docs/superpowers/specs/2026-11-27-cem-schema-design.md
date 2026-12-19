# CEM hub schema — design

Date: 2026-11-27 · Status: draft for approval, revision 10 ·
Schema file: [2026-11-27-cem-schema-draft.sql](2026-11-27-cem-schema-draft.sql)

Revision 3 followed two rounds of cold adversarial review and the owner's answers to the calls and open
questions of revision 2. Section 13 records what the reviews found and what changed. Revision 4 applies
the owner's rulings on the three interpretations: bundle quantities must match (a mismatch is an error to
review), everything is UTC with no time-zone setting in this database, and audit mode is confirmed.
Revision 5 adds the feed registry and feed health: a table of expected feeds, three views that say which are
late or unhealthy, and a rule that nothing loads for an unregistered feed.
Revision 6 applies the third review's data-model findings.
Revision 7 adds the third review's scale fixes (yearly partitions, a stored ticket chain, discovery that skips hubs) and the owner's answers to the open questions (phased cut-over, splits of shared identities, add-ons and renewals as contracts).
Revision 8 applies the findings of the pre-push review of revision 7 (section 13.1).
Revision 9 applies the findings of the second pre-push review, which reviewed revision 8 (section 13.1): the rebuild queue now names the identity it rebuilds, the cut-over dates refresh once at commit, and the `stopped` load status and two more audited tables are folded in.
Revision 10 applies the findings of the third pre-push review, which reviewed revision 9 (section 13.1): the cut-over dates refresh only for the account families a transaction touched, a customer lock replaces the share lock on the customer row, the rebuild queue and the refresh requests cannot be edited, and the queue now sees every change that moves a ticket, an alert or a service-target result.
A fourth review of that work (13.1) found 11 more findings and three of the third review's fixes only partly done; this revision 10 also applies them (the "fix round" table in 13.1): one commit-time refresh per transaction, row locks instead of an advisory lock per customer, a scoped refresh that is faster than the full one, the old root of a re-parented family locked, one lock for every edit of a cut-over row (the V round, an owner decision), and the small ones.

Migration `b0002` (2026-12-18, section 13.4) applies five fixes from the architecture review, with the owner's leave to change tables: a scoped `summary.claim_rebuild(text[])`, assignee audit rows without e-mail, name and user name, a finished ingest job keeps its attempt record, `stopped` in `landing.v_feed_run_daily`, and `core.source_system.key_format` in place of the `'salesforce'` code test. The draft DDL carries the same state.

## 1. Intent

CEM (Customer Enterprise Management) is a PostgreSQL hub that gives one view of every customer across
systems that each know the customer differently. The source systems keep the low-level records. CEM keeps
key metadata, the correlation between systems, and aggregates, and always links back to the source record.

**Why now.** We are a managed service provider. For the next year every customer is spread across legacy
and new systems (three ticketing systems, two alert platforms), each with its own service targets. Nobody
can see the whole picture, and nobody can confirm that an offboarded customer has been deactivated everywhere.

**Who uses it.** Customer and tech support, customer success managers and operations day to day. Directors,
VPs and executives use it as a command-center view. Sales acts on overages. Finance and leadership use it
for cost, margin and pricing analysis.

## 2. Goals, non-goals, anti-goals

**Goals**

1. Look up a customer by any ID from any source system and see every other ID and its status.
2. Discover which records belong together by following the references sources hold to each other,
   transitively, with manual matching where discovery cannot decide.
3. Know from the deals which account families are in term, out of compliance, or due for offboarding, and
   verify that an offboarded customer is deactivated in every system.
4. Show tickets from legacy and new systems side by side, normalized, while keeping each system's own
   statuses, service targets and success measures.
5. Measure the alert automation platform: enrichment, routing, rule evaluation, and the share of alerts
   that never reach a person.
6. Break SKUs and bundles down to offering and product family (business unit), with quantity.
7. Roll everything up and down the account hierarchy, which follows Salesforce.
8. Compare quantity sold with quantity observed; an overage goes to sales, a health finding goes to support.
9. Capture revenue and operational (people) cost drivers so margin can be analysed by customer, offering
   and family.
10. Hold the customer journey from purchase to offboarding, and a churn-risk score that lets support and
    operations prioritize work. Marketing and lead events are future state.
11. Take a new source system by adding rows, not tables.

**Non-goals (not part of this design or this build)**

- Ticket, alert or finding content: descriptions, comments, payloads, messages.
- Personal data of customers' people. (Our own staff's names, usernames and emails are stored.)
- Access control: roles, grants and network rules are set up by infrastructure outside this scope.
- The loaders, the scheduler, and the jobs that fill the summary tables.
- The cost allocation and margin calculation rules; the churn scoring method.
- Dashboards, the cost-entry form, and the steward screens.
- Observability of the automation platform. CEM records that a step ran, whether it completed and how long
  it took, nothing more.

**What "build" means for this document:** the schema, the partition upkeep helper, and tests that prove the
rules in sections 5 and 11. Everything in the non-goals list is a later plan of its own.

**Anti-goals (would make it a failure even if it works)**

- A record dropped or hidden because it has no customer match or no SKU mapping.
- A ticket counted twice because it was migrated, or counted at all while in audit mode.
- A second copy of the source systems: CEM storing content it only needs to link to.
- A legacy system's own success measures lost in normalization.
- Anything that fails silently: a missing partition, a stale summary, a half-built day.

## 3. Constraints

- **Azure Database for PostgreSQL flexible server, version 18**, reached through a web app.
  - There is no superuser. Extensions must be allow-listed in the server's `azure.extensions` parameter.
  - The scheduler extension (`pg_cron`) needs `shared_preload_libraries`, which means a restart.
  - The built-in connection pooler (PgBouncer) pools per transaction, so the app must set the audit actor per
    transaction, not per session.
  - Every advisory lock in the schema is transaction-scoped (`pg_advisory_xact_lock` and
    `pg_advisory_xact_lock_shared`) and is released at commit or rollback, so all of them are safe behind PgBouncer
    in transaction mode. The schema takes no session-level advisory lock.
- Three source-system migrations (ticketing and alerting platforms moving to new ones) are in flight for the next
  year; legacy and new systems must coexist in every table. (These are not database migrations: those are in
  section 12.)
- Eight years of inconsistent SKU history; the same bundle is sold with quantity in different places.
- Costs are entered by hand through a form for now.
- The unit of sale and measurement is the endpoint (workstations and servers). It may move to identities,
  and the health database itself may be replaced.
- **Everything is retained.** Backfill is 18 months for active customers and 12 months for former customers
  whose product ended in 2026. Nothing is dropped after that.

## 4. Approaches

Three were considered.

1. **Layered plain Postgres — chosen.** `landing` holds source records as received, stored as changes.
   `core` holds the normalized tables. `summary` holds daily rollups. `fin` holds money.
   Built-in yearly partitioning; two small contrib extensions.
2. **Same layers, extension-heavy.** A time-series extension for rollups, a graph extension for hierarchy
   and identity, vectors for fuzzy matching. More capability, more operational burden.
3. **Full daily snapshots with views on top.** Simplest to load, but storage grows fast, history is only
   daily, and every report pays the normalizing cost at read time.

### 4.1 Extensions and layering, revisited against the final scope and challenged twice

| Choice | Verdict | Reasoning |
|---|---|---|
| Layering | Holds | Every later need landed in an existing layer: telemetry in the measures table, the journey as one event table, risk as a summary, deals beside sold lines. `fin` is a separate schema so infrastructure can restrict money in one step |
| Time-series extension (TimescaleDB) | No, with a trigger | Both reviewers agreed. On Azure it is the open-source edition, without compression or continuous rollups. With "retain everything", the tables to watch are `alert_step` and `alert`. Reconsider, or aggregate steps at load time, if alert steps reach several million a day. At the owner's volume (2 million alerts a year) they are far below that |
| Graph extension (Apache AGE) | No | Transitive identity discovery was added in this revision and is the most graph-like need. It runs on built-in recursive queries because groups are small (a handful of identities per customer), and an identity with more than 25 edges is skipped as a hub. The hierarchy is capped at 10 levels |
| Vectors (pgvector) | No | Embeddings are useful on text content, which CEM does not store. Name matching uses trigram similarity |
| Warehouse for BI | Not now | BI reads `summary` tables, ideally on a read replica. Per-job and per-rule automation history is kept in a summary table |
| Partitioning | Five tables, yearly, no default partitions | `alert`, `alert_step`, `measure_daily`, `journey_event`, `landing.source_record`. A row with no partition is refused, loudly. Summary tables are not partitioned. Yearly, because 2 million alerts a year does not need finer pieces and a year needs few partitions and few locks. BRIN time indexes keep a day's rollup from scanning a whole year |
| Partition upkeep | `pg_cron` calling the schema's own helper daily, one statement per table | The helper makes every year it can and names a year that fails in a warning. A view shows how many contiguous years exist from the current year, so a hole is visible and is the alarm |
| Snapshots versus deltas | Both, by data kind | Records are stored as changes and their history is kept permanently. Measured values get a daily snapshot. High-volume streams skip the landing layer |
| Extensions used | `pg_trgm`, `btree_gist` | Standard contrib modules, offered on Azure |

**Note, 2026-12-18.** The owner first asked (2026-12-17) for TimescaleDB, Apache AGE and pgvector to be enabled by a migration, and
then decided that they are **optional**: a hub installs and runs on stock PostgreSQL 18 with only the contrib extensions above.
`cem db extensions enable [NAME ...]` creates them on a server that has them (`timescaledb` also needs
`shared_preload_libraries`; `age` does not, though preloading it changes how `TRUNCATE` behaves in a database without the extension, see the README); it is not a migration. The reasoning and verdicts above are unchanged: **nothing uses them**
(no hypertable, graph or vector column exists, and the schema has no dependency on them), and CEM stores no content for
them to work on: the non-goal on ticket, alert and finding content stands.

## 5. Design decisions

### 5.1 Decided by the owner

**Volume, curation and load order**

- Alert volume is about 2 million a year, about 5,500 a day. Steps per alert are not known yet. Ten is assumed,
  which is 20 million step rows a year.
- The owner curates identity links, SKU mappings, product mappings and code mappings.
- Load order: Salesforce first, then ServiceNow together with the old automation platform.

**Identity and hierarchy**

- CEM owns a neutral customer record; every source ID, Salesforce included, attaches to it.
- The hierarchy follows Salesforce. A steward can override a customer's parent; the override is recorded.
- Sources reference each other unevenly (A and B may share an ID; D may need A to reach C). CEM must follow
  those references transitively to discover matches, and allow manual matching.
- Shared tenants need to be flexible. By default a shared identity is linked to the family's common ancestor.
  Where the source names the account (a site or a sub-tenant), each one is loaded as its own source identity
  (`entity_kind` `site` or `tenant`, `source_parent_key` set) and linked to its own customer. Where the source
  cannot tell the accounts apart, a steward splits the identity across customers by shares in
  `core.identity_allocation`. All three keep "one customer per identity at a time".

**Deals, contracts and offboarding**

- Every opportunity has product lines, each with a SKU and a product start and end date.
- A contract may sit on a child and cover the parent, on the parent and cover the child, or each may have
  its own. Reporting shows one view for the family, with each account separate beneath it.
- Past the product end date with the renewal closed lost: the customer shall be offboarded. Past the end
  date with the renewal still in progress: out of compliance with their terms.
- The source generates the renewal opportunity automatically and it points at the deal it renews. Add-ons
  (`expansion`) and amendments attach to the deal they extend, and their lines count toward that deal's term.
- Catalog is product family (the business unit) → offering → SKU. An opportunity may list the bundle SKU
  and the offerings inside it, with the quantity on the bundle, on each offering, or both.
- Revenue split across a bundle is not needed. The breakdown exists to separate offerings for operational
  and customer success metrics.
- The unit is the endpoint (workstations and servers).

**Tickets and automation**

- Alerts become tickets. Many alerts can fold into one ticket. Tickets can be parents of other tickets, and
  children can be of a different class.
- Each ticketing system has its own service targets; the measurements are the same.
- The new ticketing system has an audit mode. Audit-mode tickets are captured separately for visibility
  only; service targets and customer interaction count only after audit mode is done.
- Automation path: enrichment jobs → possibly routed straight to the customer → evaluated against
  threshold, pattern and exclusion rules, global or per customer. A step succeeds when its job completes.

**Data kept**

- Metadata only for tickets, alerts and health findings, with a link back to the source.
- Our own staff's names, usernames and emails are stored. Customers' are not.
- Everything is stored in UTC and checked to be UTC. A day in any rollup or term check is a UTC day.
  Each user's local-time view is a personal setting held in the web app's own database, which also holds
  saved views, tokens and user accounts. None of that lives in CEM.
- Bundle quantities: the bundle line and the offering lines of one deal are expected to match. A quantity
  only on the bundle applies to each offering in it (10,000 on the bundle and 0 on the lines means 10,000
  of each offering). If both carry a quantity and they differ (10,000 against 1,000), it is likely a typo.
  A quantity of 1 is not a typo: someone might put 1 instead of a discount. A 1 (or -1) on one side against
  more than 1 in absolute value on the other means "not stated". The other side counts and nothing is flagged.
- An audit-mode ticket is a shadow copy. It is stored and flagged, listed in its own view, and left out of
  every count and service-target result. The legacy ticket keeps counting until the flag is cleared; then
  the new ticket takes over.
- Cut-over is a configuration, and it is phased by customer. While a system is in audit mode its records are
  shadows. Once a cut-over is set, the new system holds only the net-new records and the old system stops:
  the new system's records dated before the cut-over are shadows, and the old system's records from the
  cut-over on are not counted. A customer that has not cut over yet stays on the old system, and the new
  system's records for it are shadows until a row exists for it or for everyone.
- Backfill 18 months for active customers, 12 months for former customers whose product ended in 2026;
  retain everything going forward.

**Feeds**

- CEM tracks every feed's expected cadence, last success and health, and lists late feeds.
- A load run has the status `stopped` when a pause or cancel ended it before the end of its data. It is neither a success nor a failure, and it needs a finish time. A backfill run never counts as a feed's last success, and never counts as a failure in a row: `consecutive_failures` counts only the failed runs that are not backfills after the last run that is not a backfill and succeeded (`last_failure_at` and `last_error` still show a failed backfill). The owner approved the first two rules on 2026-11-28; the last is a call of revision 10 (5.2, item 52).

**Money and scope**

- Operational (people) cost is the margin focus; license and infrastructure are cost of goods. Costs are
  entered by form.
- Table restrictions are handled by infrastructure, outside this scope.
- Leads and marketing are future state. Product telemetry and churn risk follow the same philosophy.

**Migrations**

- The database migrations are in `migrations/` in this repository (`migrations/sql/*.sql`, applied by Alembic revisions in `migrations/versions`). There are two (revision ids `b0001` and `b0002`, so that a database of the old chain, which used `0001` to `0010`, fails loudly): `b0001` (file `0001_baseline.sql`) is the baseline, the whole schema as one ordered SQL file (it replaced nine earlier migrations, since no hub had been deployed), and `b0002` (file `0002_review_fixes.sql`) is the review fixes of section 13.4. Revision numbers of this design and migration numbers are two separate sequences: revision 10 of the design is the state `b0001` creates, not a migration number. The schema file is the target state the migrations converge to. A database built by the migrations differs from the file in a few deliberate places only: the `load_batch` indexes for the feed-health view, the partial unique index `rejected_row_open_key_idx` (reject dedupe, an ingest-service index), the `COALESCE` form of `landing.v_feed_health`, the `RANGE` filter of `core.v_partition_horizon` (the LIST-partitioned `landing.shadow_record` is not listed), the position of `summary.rebuild_queue.queued_xid` (last column), the ingest tables, and the rows of `core.audit_log`: the draft's own seeds of `core.unit_conversion` pass its audit triggers and leave 2 rows there, a migrated database has none (its seeds came in before the triggers). `tests/integration/test_schema_rev10_db.py` compares the migrated catalog with the file and proves it; `tests/schema/run_migrated.sh` runs the regression scripts against a migrated database.

### 5.2 Calls made on your behalf — check these

**How your three rulings were applied (revision 4)**

1. **A mismatched deal is counted provisionally at the larger figure and put on the review list.** You
   ruled that the quantities must match; the database still needs a number while the typo stands. The
   larger is used so that a typo never raises a false overage with sales. The deal leaves the list when
   Salesforce is corrected or a steward records which side is right (bundle, lines, or both added).
   A 1 against a larger quantity is read as "not stated" (see 5.1) and is not listed; both sides must be
   above 1 in absolute value and differ. The 1 is judged on the quantity as typed, before any ratio or unit
   conversion. The comparison is made on every start date of the deal and on the day after each line ends,
   using the lines in force that day, so a ramp (bundle 100 all year, offering lines 40 then 60) is caught,
   and so is a mismatch that begins when a line ends. Two other cases are also counted
   provisionally and listed: several bundle SKUs of one deal that map the same offering (their quantities
   are added), and lines of one offering in units that cannot be converted. A steward can end any of these
   by choosing a mode, including `fixed`, which states the number outright. Only won deals are listed. Quantities
   from different deals are added for the days each is in force, so a negative amendment nets off and a
   mid-term add-on counts from its own start date.
2. **UTC is enforced, not only assumed.** Every table refuses a write from a database session that is not
   set to UTC (or one of its aliases such as GMT, with an offset of zero right now) and to the date style
   ISO, MDY exactly, so a timestamp sent without an offset cannot be read as local time and 03/04/2026
   cannot land on different days in different sessions. The guard fires on insert,
   update and delete, and sits on every partition as well as every table. Every day calculation
   names UTC explicitly, so reads are right in any session. The `reporting_time_zone` setting and the
   settings table are removed. Loaders must still convert a source's local timestamps before sending
   them; the database cannot tell a wrong instant from a right one.
3. **Audit mode is unchanged** from revision 3 and now sits under 5.1.

**Identity**

4. **Links are dated and never repointed.** A wrong match is ended and replaced. The database refuses two
   customers for one identity at the same moment, across all history. A link cannot be deleted or truncated,
   and once ended its end cannot move. Its start can be corrected only while the link is a proposal
   (including in the update that confirms it); once confirmed it is frozen. A link's status moves only from
   proposed to confirmed or rejected: a confirmed link stays confirmed until it ends, and a rejected link is
   final. An identity can have only one open proposal for the same customer, so a retried load does not
   stack up duplicates. History cannot be rewritten.
5. **Reports use an identity's current customer, or its last one if the link was ended.** Offboarding ends
   links, and that must neither hide a still-live identity nor move the customer's past activity into the
   "unmatched" bucket.
6. **Discovery proposes; a person confirms.** For each group of connected identities it proposes "link to
   the one customer already in the group", "create a customer for this group", or flags a conflict when the
   group already contains two customers. If all the customers are in one account family it says so
   (`conflict_same_family`) and suggests the family's top customer. Group membership uses each identity's
   last customer, so an offboarded customer's identities are not proposed as a new customer.
7. **Same ID in two systems counts as a match only where a rule says those two systems share IDs.** A short
   numeric ID that happens to exist in two unrelated systems must not link them. Keys match
   case-insensitively, except on a rule marked as carrying Salesforce IDs: those match in the 18-character
   form with case ignored (that form is case-insensitive by construction, so a key stored in lower case still
   matches). Two 15-character IDs that differ only by case stay apart, because their 18-character forms differ.
8. **An identity belongs to one customer at a time.** A tenant shared by a parent and its children is
   linked to their common ancestor by default. Where activity must be split, allocation shares do it (see
   5.1), and the link itself still names one customer.
9. **Merging duplicates goes through one procedure.** It moves current links and children to the survivor
   and handles the case where the survivor sits anywhere under the duplicate, and the case where the
   duplicate sits under the survivor (nothing to lift). The lift it makes is marked
   as a merge override and gives way the next time Salesforce changes the parent; a steward's own override
   stays until a steward removes it. It marks the duplicate merged last. The database accepts that mark only
   when no open link and no child customer still points at the duplicate, and no session setting can switch
   the check off. The mark locks the customer row `FOR UPDATE` before it looks, and every insert or update of a current
   link, and every child that names the customer as its parent, reads the customer row `FOR KEY SHARE`, so a link or a
   re-parent that is pending when the mark runs makes the mark wait for it, and one that arrives after waits for the mark.
   A merged customer therefore cannot gain a current link or a child. `FOR KEY SHARE` does not conflict with an ordinary
   update of the customer (a Salesforce rename) or with another `FOR KEY SHARE`, so a rename never waits for a link and two
   loaders never wait for each other. These are tuple locks: they take no slot in the shared lock table (an advisory lock
   per customer ran the table out of slots at 15,000 links in one statement). The mark is
   refused outside READ COMMITTED, because under a stronger level its checks could run on a stale snapshot. If the survivor
   already holds an open proposal for an identity that the duplicate also had, the duplicate's proposal is ended and
   not repeated; if it holds a confirmed open link for that identity, or the duplicate's own confirmed link for it moves in
   the same statement, the duplicate's proposal is ended and no proposal is moved, because one could never be confirmed;
   and a survivor's open proposal for an identity whose confirmed link it receives is ended too. A
   link that has not started yet is ended one microsecond after its start. Everything else that still names the
   duplicate (ended links, costs, service targets, past summaries) resolves to the survivor when read.
10. **Salesforce IDs are stored in 18-character form.** A 15-character ID typed into a lookup is converted.
    The lookup compares Salesforce IDs in 18-character form on both sides with case ignored, so a key stored
    as 15 characters is found too. IDs in other systems match case-insensitively.

**Deals and offboarding**

11. **Only closed-won deals count as sold.** A line counts on a day when that day falls between its product
    start and end dates, inclusive.
12. **Contract status is worked out per contract, then per account family.** A contract is a won deal that
    is not attached to another deal. A deal is attached only to a parent that is a live, won deal, and the
    walk down follows only won children. Its term comes only from product lines (mapped, not ignored,
    positive quantity, won deal, not ending before they start) on the deal and on the add-ons and amendments
    attached to it; a line with no end date
    runs until further notice, so the contract is in term. The renewal that points at the contract decides:
    open means out of compliance, closed lost means offboard due, an unmapped stage means needs stage mapping,
    won means renewed. A contract with no linked renewal falls back to the family's latest renewal closed or
    created after its end. A family is in term if any contract is, otherwise the worst state of its
    contracts counts, in the order needs stage mapping, out of compliance, offboard due, lapsed.
    `lifecycle_status` on the customer is still set by a person or a loader rule; a view lists families that
    are due for offboarding but not yet marked.
13. **A line whose SKU has no mapping in force on its date uses the mapping of the SKU that replaced it,
    and so on down the chain** (up to 10 steps); the first SKU with a mapping in force wins. A SKU is on the
    unmapped list when nothing on its chain is mapped, or when it is sold on a line in force today with no
    mapping in force today.
14. **Unmatched identities, unmapped SKUs and unmapped product text are work queues.** Unmapped quantity is
    shown as its own line, never as zero.
15. **No overage is claimed unless both sold and observed exist in the same unit**, directly or through a
    stated conversion. Workstation and server convert to endpoint one for one. Lines of one deal are
    converted to the offering's default unit before they are added; where no conversion exists the units
    stay apart and the deal is listed. Unmapped quantity adds all lines, bundle or not.
16. **Overage is judged on the whole family**; each account's own figures are kept beneath it.

**Tickets and automation**

17. **Both values are kept** for status, severity, priority and class: the source's own, verbatim, and a
    normalized one from a per-system mapping table.
18. **Product text on a ticket maps to an offering through a curated table.**
19. **Tickets are not partitioned;** alerts, alert steps, measures, journey events and landing records are, by year.
20. **Dirty source data is loaded and flagged, not rejected.**
21. **Service targets can be keyed on priority, severity, class or customer**, with an explicit precedence.
    CEM evaluates wall-clock targets. For business-hours targets it records the source's own verdict,
    because CEM holds no business calendars.
22. **A migrated ticket is counted once, as its newest live row.** It keeps the earliest open time and the
    total effort of the whole chain, however many hops. A hop that is deleted, in audit mode or excluded by a
    cut-over does not make an earlier hop count again: a ticket counts only if no later hop of its chain is
    live. Each ticket stores the root and depth of its chain, kept by a trigger, so the view needs no
    recursion. A child filed under any hop of a chain follows the chain's live row. An alert linked to a
    ticket follows its chain too (`effective_ticket_id`). Service-target results of the counted
    tickets are in `core.v_ticket_sla_effective`.
23. **An alert may link to a ticket for any decided outcome**, because platforms open and auto-close
    tickets for audit.
24. **An alert's received time is part of its identity.** Every loader event for an alert must carry it.

**Money, time and history**

25. **Entered cost is the authoritative total. Labor rates are only a key for spreading it** across
    customers by effort.
26. **Cost entries are immutable.** A correction is a new row that supersedes the old one. The form
    supplies a submission ID, so a double submit is refused. A cost entry is marked superseded by a trigger
    when its superseding row is inserted, and no other change to a cost entry is allowed. The cost table and
    both audit logs refuse TRUNCATE.
27. **Open backlog and risk scores are snapshots** and are never restated.
28. **Changes that affect past rollups queue a rebuild**: a link change, an allocation change, a hierarchy
    change or merge, a ticket or alert that is inserted, changed or deleted, a service-target result that is
    inserted, changed or deleted, a change to a deal, a sold line, a SKU, a unit conversion, a measure definition,
    a SKU mapping, a deal decision or a cut-over row. Every insert, update and delete of a ticket, of an alert (on
    the table or on any partition) and of a service-target result queues. There is no filter on the day, so a load
    that straddles UTC midnight still queues. An update queues only when a column outside a short housekeeping
    list changed (see 42). A ticket or alert rebuild names the source identity whose daily rows the job deletes and
    rebuilds from a start day; a record that names no identity has its own scope. A ticket's start day is the
    earliest of its opened, resolved and closed days and, for a migrated ticket, the start of its chain, and the
    identity of every hop of the chain is queued, because the counted row can move from one identity to another.
    Deleting a whole chain in one statement does the same: the chain start is worked out from the deleted rows and
    the rows that remain. An update that changes only status, resolved time or closed time starts from the earliest of
    today and the old and new resolved and closed days. A service-target result that is updated queues every
    ticket named by a row that has no identical counterpart on the other side (the whole row but `evaluated_at`),
    so moving a result to another ticket or another policy queues both tickets. The key of a ticket and of an alert
    can never change (an update of `ticket_id` or `alert_id` is refused), because a changed key would look like two
    rows to these triggers. A change to which records a cut-over covers queues a ticket or alert rebuild from the
    earliest complete day. A cut-over row for everyone queues every identity (`ticket_all_day`, `alert_all_day`). A
    per-customer row that adds a system pair, removes the last row of a pair or moves a row to another pair or entity
    does too, because it changes what every uncovered identity and every record with no identity is measured
    against (see 34). Every other change (a confirmed link, the hierarchy or a merge, a per-customer row that only
    moves a date) queues each identity whose window changed, and every identity of any migration chain that has a ticket
    on such an identity (see 37). One transaction queues the same identity or scope once for the same or a later
    start day. The rollup job claims its own scopes with `summary.claim_rebuild(text[])` or reads them and marks the rows it read (see 36), and a row for every identity
    supersedes the single-identity rows of the same entity from the same day on (see 49). `summary.v_rebuild_pending`
    is a read-only monitor with one row per scope and target.
29. **High-volume streams (alerts, steps, journey events, measures) skip the landing layer.** Landing keeps
    the change history of record-type entities.

**Calls made in revision 7 that you did not state**

30. **Partitions are yearly.** At 2 million alerts a year a month is too fine: it means twelve partitions a
    year per table and many more locks for no gain. A year needs one. The schema creates 2025 through the
    current UTC year plus 2, and a daily job keeps adding years. Nothing is ever dropped.
31. **An identity with more than 25 edges is a hub.** Discovery ignores a hub's edges and
    `core.v_identity_hub` lists it for a steward, who links it by hand. One account that thousands of tenants
    point at would otherwise pull all of them into one group. I picked 25 because a customer rarely has more
    than a few dozen records across all systems. Discovery also stops after 20 passes, so a chain of more than
    20 links is split.
32. **Allocation shares may add up to less than 1.** The database refuses a total above 1 (checked at commit,
    on every day a share starts). A total below 1 is allowed: the rest stays with the linked customer in
    the allocated views, and `core.v_allocation_issue` lists the identity so a steward can confirm it. A total within 0.00001 of 1, the
    bound included, counts as 1, in the check and in the views alike: the check refuses only when the total is above
    1.00001, so three shares of 0.333334 are accepted. The check takes an advisory lock for the
    identity (class `CEM1`) and gives up after 5 seconds. It refuses to run under any isolation level except READ COMMITTED,
    because under a stronger level it could not see a share that another session has just committed. The issue
    view resolves merged customers before it tests the family.
33. **A won add-on or amendment with no parent deal, or whose parent is deleted or not won, counts as a
    contract of its own.** It is not dropped. It
    is listed in `core.v_deal_unattached` until a steward attaches it. A lost one is neither counted nor listed.
34. **Details of the cut-over rule.** A row that names a customer covers that customer's whole account
    family, so a row on a child also covers the parent and the siblings. It wins over the row for everyone.
    If two rows cover one identity, the lower row number wins. A row for everyone queues a ticket or alert
    rebuild of every identity from the first day that has a built summary, whether it is added, removed,
    re-pointed or only moved in date, because a migrated ticket whose successor becomes a shadow switches its
    counted row on the start of its chain, which can be as old as history. A row for one customer queues the
    identities whose windows changed (see 37), and also the whole entity from the first complete day when it changes the
    set of system pairs: the first row of a pair makes every uncovered successor record a shadow, the last row of a
    pair going back or a row moving to another pair or entity flips them again, and an identity that no row covers has
    no window to notice, nor does a record with no identity. A row for a measure queues
    a sold-versus-observed rebuild from the first built day, or from the earlier of the old and new date when only
    the date moved. A measure has no effective view, so the summary job must apply the table to
    `core.measure_daily`. Health findings have no rollup, so nothing is queued for them.
    A system that is the successor of two pairs gets the later date; one that is the legacy of two pairs gets
    the earlier date. The dates that result for each identity are stored (see 37). TRUNCATE is refused on
    `core.source_cutover`, because it would leave stale windows, queue nothing and write no audit row. Delete
    the rows instead.
35. **The fallback renewal compares against the day CEM first stored the deal.** That is not the day it was
    created in Salesforce. For a deal loaded long after it was signed, almost any renewal of the family
    counts as "created after" the end date. A link in `renews_deal_id` avoids the guess. A renewal that is
    linked to another contract can also serve as the fallback for one with no link.
36. **Queue rows are marked only after their work is built.** The Python rollup (`cem summary rollup`) owns `ticket_day`, `ticket_noid_day`, `ticket_all_day` and the three alert scopes: it reads them with a plain `SELECT` and marks only the rows it read; any other consumer uses `summary.claim_rebuild(text[])` with its own scopes, and the zero-argument form must not run while the rollup does. `summary.claim_rebuild()` marks every
    unprocessed row processed in one statement and returns one row per scope and target, with the earliest day
    and a row count. A failed run rolls the claim back. A trigger never reads another transaction's queue rows.
    It skips a row only when its own transaction (matched by transaction id) already queued the same scope and
    target from an earlier or equal day. A skip based on another transaction's row would lose a change if the
    job claimed that row before the writer committed. The target of a row is an identity for a day scope, a
    customer for a customer scope, and nothing for the scopes that cover everyone. A trigger on the queue sets the
    de-duplication key to the writer's own transaction, and a second trigger refuses any later change to a queue row
    except marking it processed (`processed_at` from NULL to a value, which is all the claim does), so a writer cannot
    plant a key, or move one to a future transaction, that makes another transaction skip (see 50). Processed rows
    stay until `summary.purge_rebuild_queue()` deletes the ones older than 30 days; it runs daily. To test the purge
    with an old processed row, a test sets `processed_at` to an old time while marking the row processed (allowed: the
    one permitted change). Disabling the trigger `rebuild_queue_refuse_update` as the table owner is needed only to
    re-date a row that is already processed, or to change `queued_xid`.

**Calls made in revision 8 that you did not state**

37. **Cut-over dates are stored, not computed per query, and refreshed once at commit, for the families a
    transaction touched.** The date that applies
    to an identity depends on its customer's account family, and computing it for every row was far too slow once
    cut-over rows existed. `core.cutover_identity_window` holds one row per covered identity and system pair, and
    `core.refresh_cutover_windows()` keeps it equal to what the cut-over rows give. Statement triggers on
    `core.source_cutover`, `core.identity_link` and `core.customer` do not refresh inline. They record in
    `core.cutover_refresh_request` which customers the transaction touched (the customer of a confirmed or ended link;
    a customer whose parent or merge target changed, with the old and new parent and merge target; the customer of a
    per-customer cut-over row), or one row with no customer, a full marker, when the change can alter windows outside one
    account family (a cut-over row for everyone, or a per-customer row that adds a pair, removes the last row of a pair or
    moves a row to another pair or entity). A deferred constraint trigger runs the refresh once when the transaction
    commits, and recomputes only the account families of the recorded customers. A bulk load of links, or a merge,
    refreshes once. The refresh takes its advisory locks first and only then looks for any cut-over row on those families, or any stored
    window of their identities, and does nothing when there is none: a skip before the locks would reopen the race
    between the first cut-over row and a link change, which this closes in both orders. (A commit that touches a customer therefore takes the family locks even when no cut-over row exists
    anywhere near it; this was decided by the schema owner's session and accepted.) A read inside a
    transaction sees the windows as of the last commit. The refresh queues a rebuild for each identity whose window
    changed, only for the entity whose window changed, from the earliest complete day, plus every identity of any
    migration chain that has a ticket on a changed identity, and queues nothing when no day is complete. A nightly full
    refresh and a check that `core.v_cutover_window_drift` is empty are the safety net. The locks and the retry rule are in 47.
    Measured on the revision 9 schema and on this one, for a fixture of families of a top customer and three children
    with 2 identities per customer: with 4,000 cut-over rows, one insert and commit of a link on a warm connection took
    108 ms for a covered customer and 109 ms for an uncovered one, and now takes 2.1 ms and 1.0 ms; on a fresh connection
    126 to 147 ms (covered) and 128 to 136 ms (uncovered) became 7.8 to 11.9 ms and 4.7 to 7.3 ms. With 8,000 rows on
    a fresh connection 282 to 328 ms (covered) and 264 to 316 ms (uncovered) became 7.5 to 11.5 ms and 4.7 to 7.5 ms.
    The reviewers measured 403 to 420 ms at 4,000 rows and 670 to 681 ms at 8,000 for one confirmed link, 19.2 s and
    33.6 s for 50 links in separate transactions, and, with 12 concurrent committers at 8,000 rows, 4 commits failing
    on the old 5 second lock timeout. The lighter harness used here did not reproduce those 12-way failures, but 12
    concurrent committers on 12 different families, and 12 on one family, all succeeded after the change. The earlier
    0.2 to 0.4 s per coverage-changing commit no longer holds, and the doc no longer claims it.
    Those figures cover commits that touch one family. The fourth review measured what a commit that touches many
    families or many customers costs, and found it quadratic; the fix round (items 53 and 54 and the table in 13.1) measured it
    again: with 20, 50 and 100 covered families (one link in each; 5,000 customers in families of 5, 20,000 identities,
    4,000 cut-over rows) a commit took 40, 234 and 872 ms before the fix and 9, 11 and 19 ms after, against a full recompute of
    165 ms before and 82 ms after; and a transaction that touched 1,000, 4,000 and 16,000 customers took 135 ms and
    1.41 s to commit before the fix (the 16,000 could not even be loaded, item 48), 96 ms, 1.32 s and 22.0 s with only the
    per-customer firing left unfixed, and 19, 26 and 46 ms after.
38. **No guard depends on a session setting.** Any session can set a custom setting, so a guard that reads one
    can be switched off by the session it guards. The cost-entry, merge and hierarchy guards work from the
    rows and triggers alone.
39. **Functions pin their search path.** Every function written in plpgsql, and every trigger function, sets
    `search_path = pg_catalog, pg_temp` and qualifies its names. SQL functions that the planner can inline have
    no SET clause, because one would stop the inlining. Their bodies use no operator or function call that
    needs an implicit cast: literals are typed (`0::numeric`, `'UTC'::text`) or the operator is written
    `OPERATOR(pg_catalog.=)`. Without that, an operator planted in a schema on the caller's path could win. A
    test plants 176 cross-type operators and checks that none is picked up. That protection holds when `pg_catalog` is
    searched first, which is the default; a caller whose path names another schema before `pg_catalog` could still be
    redirected by an operator planted there with exactly the argument types. `core.deal_quantity`, the one inlined function
    that compares and adds, does not depend on the path at all: every operator in it is `OPERATOR(pg_catalog.x)`, `abs` is
    `pg_catalog.abs` and the mode is tested with a searched `CASE` (a test plants `numeric =`, `numeric >`, `numeric +`,
    `text =` and `abs` in a schema placed first, and the answers do not change). The other inlined bodies are narrower
    claims: typed literals, when `pg_catalog` is searched first. `core.sf_id18` has no SET clause
    because it is an index expression, and its body needs no cast. Write roles must not have CREATE on any
    schema (section 11).
40. **Audit covers the curated tables, and three of them only in part.** Audit triggers also cover shared-key
    rules, unit conversions, service-target policies, measure definitions, exchange rates and sold-line prices. On
    `sku` the audit fires for a change to `is_ignored` or `replaced_by_sku_id`, for an insert that sets either, and
    for deletes. On `assignee` it fires for a change to `team_id`, for an insert that sets it, and for deletes. On
    `identity_xref` it covers manual evidence: an insert of a manual row, an update when the row is manual before or
    after it (so demoting a manual row to a field reference is recorded) and a delete of a row that was manual. A
    loader's refresh of the other columns is not audited.

**Calls made in revision 9 that you did not state**

41. **Cut-over windows exist for every identity of a covered customer, on every pair of the entity.** That
    includes identities on other systems: a ServiceNow ticket that carries the customer's Salesforce identity must
    follow the customer's phased cut-over. I tried keeping windows only for identities on the pair's own systems
    and reverted it, because such a ticket then ignored the cut-over. The price is a larger window table and a
    larger drift view.
42. **The rebuild triggers ignore housekeeping columns.** An update of a ticket or alert queues only when something
    outside these lists changed. Ticket: `updated_at`, `created_at`, `source_updated_at`, `source_url`,
    `source_number`, `source_product`, `source_class`, `source_severity`, `source_priority`, `norm_priority`,
    `assignee_id`, `team_id`, `on_hold_seconds`, `reassignment_count`, `source_metrics`, `opened_at_is_estimated`.
    Alert: `updated_at`, `source_updated_at`, `source_url`, `source_metrics`, `source_product`, `alert_type`,
    `source_severity`, `source_status`, `norm_status`. The trigger reads the column list from the catalog each
    time it fires, so a column added later queues by default, and a test fails until every column of `core.ticket`
    and `core.alert` is classified. A column whose type has no default btree or hash operator class in `pg_catalog` (`json`, `xml`, `point`, `box`, and
    arrays or domains of them) is compared as text, so an update of such a column never errors and a change to it is seen
    (the test is the operator class, not the existence of an `=` operator: `box` has an `=` that compares areas, and a
    role with CREATE on a schema could plant an `=` for `json` that the generated SQL then could not resolve). One thing is not covered:
    `core.set_updated_at()` compares whole rows and would fail on such a column, so none may be added to a table that
    carries that trigger without changing that function first. The statement triggers return at once when their
    transition table is empty (an update that touches no row costs 0.005 to 0.01 ms, down from 0.1 to 0.25 ms); a
    statement that changes rows costs about the same as before, 0.03 to 0.16 ms more. No cache of the comparison
    is safe against a planted object, so the comparison is built again each time a trigger fires, which is why loaders
    should write multi-row statements (see 51).
43. **The commit-time refresh needs READ COMMITTED and the schema does not enforce it for link and hierarchy writes;
    it does enforce it for every change of a cut-over row.** The allocation share check and the merge mark refuse any other
    level, and so does every change of a row of `core.source_cutover`: an `INSERT`, a `DELETE` and every `UPDATE` that
    matches a row, whatever column it sets (the pair, the entity, the customer, the date, even `note` or `decided_by`;
    `P0001`, "core.source_cutover must be changed in a READ COMMITTED transaction (this one is repeatable read)"). An
    `INSERT`, a `DELETE` and an `UPDATE` are each refused by an `IF` at the top of its own AFTER statement trigger
    (`core.cutover_refresh_after_cutover_ins`, `_del` and `_upd`), for every entity (the pair lock used to raise the
    refusal for an `INSERT` and a `DELETE`; the one-lock design of the V round writes it out in each trigger). The BEFORE
    statement trigger that takes the edit lock (55) takes none outside READ COMMITTED, so a refused statement takes no edit
    lock; it can still wait for a row or a unique key that another transaction holds and then fail with `40001`, `23505` or
    `40P01` instead of `P0001` (W-E2, item 55). A statement that matches no row passes at any level, records nothing and, outside READ COMMITTED,
    takes no lock (revision 10, L2 and M3). The id of a cut-over
    row cannot change either (`core.source_cutover_id_immutable`, `23000`; M1): the statement triggers join the old and the
    new rows on it, so `SET source_cutover_id = DEFAULT` (allowed on a `GENERATED ALWAYS` column) matched nothing there
    and skipped the refusal and the refresh request. The commit-time refresh itself does not refuse, because it runs
    on every link and hierarchy write, so refusing other levels would reject those writes under REPEATABLE READ even when
    no cut-over row exists. The remaining limit, stated precisely: a link or hierarchy write outside READ COMMITTED
    recomputes at commit on its old snapshot, so when it races another transaction's coverage commit it can miss that
    change and leave drift in `core.v_cutover_window_drift` until the nightly full refresh repairs it. The drift alert is
    therefore mandatory (44). A "full marker" fallback for the cut-over triggers was tried (revision 10, G6) and removed
    (H1): the full recompute at commit runs on the same old snapshot and cannot see the other writer's committed change.
    Loaders and the app use the default, READ COMMITTED.
44. **The window table has no audit trigger.** Every role that writes `core` can write `core.cutover_identity_window`.
    A trigger cannot tell the refresh from a direct write without a session setting, and no guard may depend on
    one (38). So `core.v_cutover_window_drift` must be monitored, with an alert on any row, and the alert is mandatory: a
    commit refreshes only the account families it touched, so a forged row in any other family stays until the nightly
    full refresh repairs it, and the view is the only thing that shows it. Nothing records who wrote it.
45. **Advisory locks are two-key locks of three classes, all transaction-scoped.** The first key is a CEM class number,
    so another role's single-key locks never meet ours: `CEM1` (1128615217) is the allocation share check, keyed on the
    identity; `CEM2` (1128615218) is the cut-over refresh, with key 0 the global lock and any other key the hash of an
    account family's root customer or of a touched customer; `CEM4` (1128615220, 0x43454D34) is the one edit lock of
    `core.source_cutover`, key 0 (55): every statement that inserts, updates or deletes a cut-over row takes it at READ COMMITTED, a date-only move included; outside READ COMMITTED such a statement is refused instead (43, 55). `CEM3` (1128615219) was the customer lock of
    links, re-parenting and the merge mark in the first version of revision 10; it is retired, because those now lock the
    customer row (9, 48) and an advisory lock per customer exhausted the shared lock table (48). (The old class 1128746289
    spelled 'CGM1', not 'CEM1', and is gone.) All are taken
    with `pg_advisory_xact_lock` or its shared form and released at commit or rollback. The share check and the nightly
    `core.refresh_cutover_windows()` give up after 5 seconds. The commit-time refresh and the `CEM4` edit lock have
    no timeout, because waiting is their normal cost and a timeout would roll back the whole business transaction. Any
    role that can connect can still take an advisory lock of its own, and the schema cannot prevent that (section 11):
    a lock held on a `CEM2` or `CEM4` key can stall writers until its holder ends, so infrastructure should grant
    connect only to roles it trusts.

**Calls made in revision 10 that you did not state**

46. **A commit recomputes only the account families it touched.** The requests record the touched customers (37), the
    refresh resolves them to the root of each account family and takes the locks first: `CEM2` key 0 shared, then
    the lock of each family root exclusively, in ascending root order, so two committers of different families
    do not wait for each other and two of the same family take turns. The roots are found again once the locks are held,
    and a family that changed while the refresh waited is locked too. A full marker, or the nightly call, takes key 0
    exclusively and so waits for every scoped refresh in flight and holds off every later one. The lock keys are the roots AND the touched customers
    themselves, in one ascending order: a customer that is re-parented or merged away was the top of its own family a
    moment ago, and a committer that cannot see that change yet resolves it as a root and takes its key, so the two meet on
    that lock (without it they took different locks and ran in parallel, and the stored windows were wrong until the nightly
    refresh; found by two reviewers, proved both ways). A transaction that needs more than 100 keys recomputes everything
    under the global lock instead, so that a bulk load does not exhaust the shared lock table. The limit comes from the lock
    table, not from the speed: the scoped refresh measured faster than the full recompute at 20, 100, 200, 400 and 800
    families on the data of item 37 (9, 19, 31, 52 and 73 ms against 80 to 90 ms), after the plan was rewritten with
    joins the planner can hash (it had been a nested loop planned for a handful of rows, which lost to the full recompute from
    about 30 families on). The cost is that such a load serializes with every other committer for its duration. Accepted.
47. **The schema sets no lock timeout on the commit-time refresh, and what to do about that.** A timeout there would roll back the
    whole transaction at `COMMIT`, and so would a `lock_timeout` a session sets itself (item 55, limit 7). A deadlock between two committers whose extra roots were found out of order is
    detected by the server and one fails with 40P01; the transaction can be retried. Loaders should batch link
    changes into one transaction (each transaction that changes coverage takes the locks once), retry on 40P01, and
    never run `SET CONSTRAINTS ALL IMMEDIATE` outside tests: it runs the refresh in the middle of the transaction and keeps
    its locks until the transaction ends, so one idle session holding them would make every later commit on those
    families wait, and a session that holds the global key shared stalls every full recompute and every commit that
    carries a full marker. The schema sets no `lock_timeout` on the path, so the guard is the server's:
    application roles should have `idle_in_transaction_session_timeout` set, which ends such a session.
    `core.refresh_cutover_windows()` is the same kind of call (it holds the global key exclusively to the end of the
    transaction): run it as its own transaction, from the nightly job, never inside application code.
48. **The customer row is locked `FOR KEY SHARE` by links and `FOR UPDATE` by the merge mark.** A link guard that read
    the customer `FOR SHARE` made a Salesforce rename wait for the link transaction (2.99 s measured) and deadlocked two
    loaders that took the customers in opposite order. The first version of revision 10 replaced it with an advisory
    lock per customer (`CEM3`), which did not conflict with a rename but occupied one slot of the shared lock table per
    customer: one insert of 15,000 proposals, or of 15,000 children under distinct parents, failed with "out of shared
    memory" at the default `max_locks_per_transaction`, and while one session held 11,000 another session's 4,000 failed
    too. `FOR KEY SHARE` is a tuple lock (no slot), conflicts with nothing a rename does and with no other `FOR KEY SHARE`,
    and conflicts with the `FOR UPDATE` the merge mark takes before it looks for links and children, so the mark and a
    link, or the mark and a re-parent, still serialize in both orders and are refused outside READ COMMITTED. This also
    closes the case that a mark under REPEATABLE READ, or a child re-parented through the foreign key alone, could leave
    a merged customer with a current link or child. A load of 20,000 proposals and one of 20,000 children, in one statement
    each, now run at the default setting. The price is a privilege: `FOR KEY SHARE` needs `UPDATE` on at least one column
    of `core.customer` (the function is not `SECURITY DEFINER`), so a role that writes links or inserts children needs a
    column-level `GRANT UPDATE (created_at) ON core.customer`, never table-level `UPDATE` (H4, L3). No column of
    `core.customer` is inert: an `UPDATE` of `created_at` fires the audit and `updated_at` triggers and the guards (it queues
    no rebuild, because `customer_rebuild` fires only for a parent or merge change, and the cut-over statement trigger
    records no refresh request), so a granted role can rewrite the column on every row (the change is recorded by
    `customer_audit`), and the grant also allows `FOR UPDATE`, `FOR NO KEY UPDATE` and `FOR SHARE` row locks that can stall
    a merge, a link or a rename. The exposure is new only for writers of child customers (the hierarchy guard): at revision 9
    (`c314beb`) `core.merge_guard` already read the customer `FOR SHARE` as the invoker, so a role that wrote links already
    needed `UPDATE` on some column, and PostgreSQL checks that same privilege for every row-lock strength (`FOR KEY SHARE`,
    `FOR SHARE`, `FOR NO KEY UPDATE`, `FOR UPDATE`), so it could already hold a `FOR UPDATE` lock too (proven on `c314beb`, W2;
    an exposure of the same kind as S10, a role that can already connect). It is accepted because infrastructure grants the column only to roles it trusts:
    `idle_in_transaction_session_timeout` (11.1) is a setting the role can change for its own session, so it protects against
    accidents, not against a role that means to hold the lock. Revoke any wider `UPDATE` on `core.customer` (table-level or
    other columns) from the roles whose only need is writing links or children, so that `created_at` is the only column they can update
    (the callers of `core.merge_customer`, the stewards and the customer loaders keep the rights they have); `created_at` is named because the audit shows its rewriting. Loaders migrated from revision 9 with only `INSERT` and `SELECT` start failing with "permission
    denied for table customer" until the grant is made.
49. **The rollup job may drop rows an `*_all_day` row supersedes.** A change for everyone queues `ticket_all_day` or
    `alert_all_day`, and the refresh can queue single-identity rows for the same change. A row for every identity of an
    entity supersedes the `*_day` and `*_noid_day` rows of the same entity whose `from_day` is not earlier than its own,
    and the job may drop them rather than rebuild twice.
50. **Queue and request rows cannot be edited.** `summary.rebuild_queue` rows change only by `processed_at` going from
    NULL to a value; any other change is refused with SQLSTATE 23000, including `INSERT ... ON CONFLICT DO UPDATE`.
    Rows of `core.cutover_refresh_request` are never updated (23001, also through `ON CONFLICT DO UPDATE`). The forcing
    of the transaction key on insert was not enough on its own: a writer could insert a row and then move its key to a
    transaction that had not started yet, and that transaction would skip its own queuing or its own refresh.
    `ticket_id` and `alert_id` cannot change either (23000, on `core.ticket`, on `core.alert` and on every
    partition, existing and future, by a cloned row trigger, also for a partition-moving update).
51. **Single-row loaders pay a small fixed cost per statement.** The comparison the rebuild triggers use is read from the
    catalog and built when the trigger fires (the reviewers measured 0.2 to 1.3 ms for a one-row statement before the
    early return of item 42). Loaders should write multi-row statements, as bulk loads already do.
52. **A backfill does not count as a failure in a row.** `landing.v_feed_health.consecutive_failures` counts only the failed
    runs that are not backfills after the last successful run that is not a backfill. A failed backfill still shows in
    `last_failure_at` and `last_error`. Otherwise a backfill that succeeded could not reset a count that a failed backfill
    had raised.

**Calls made in the revision 10 fix round (fourth review) that you did not state**

53. **The commit-time trigger fires once per transaction, not once per touched customer.** A deferred constraint trigger
    is `FOR EACH ROW`, and the request table now holds one row per touched customer, so a batched link load fired it once
    per customer: every firing after the first counted the rows the first had deleted, which cost 318 ms for 1,000
    customers, 636 ms for 4,000 and 5.78 s for 16,000 (the reviewer's measurement; about 50,000 customers would take a
    minute). The trigger now sits on `core.cutover_refresh_xact`, a table with one row per transaction (key
    `queued_xid`), armed by a statement trigger on the request table (so a direct insert into the request table is
    picked up too), and the request table carries no commit trigger. The same two forcing and no-update triggers apply to
    the new table. The migration changes the table's primary key and the place of the trigger (section 12).
54. **The scoped refresh is one statement of joins the planner can hash, and the winning cut-over row is chosen first.**
    The plan of the first version of revision 10 joined each family's cut-over rows to every customer of the family and
    to the cover of each identity through nested loops planned for a handful of rows. With 20, 50 and 100 covered
    families a commit took 40, 234 and 872 ms, against 165 ms for the full recompute, so scoping lost from about
    30 families on; and one family with many cut-over rows cost rows times identities (15 to 17 s at 500 customers and 10,000
    windows). Every cut-over row of a family covers every identity of the whole family, so the rows are reduced first to
    the one that wins per family top, entity and system pair (the lowest `source_cutover_id`), and only that row is joined
    to the identities: pairs times identities. The view `core.v_cutover_window_expected` uses the same shape, so the nightly
    recompute and the drift check profit too, and gives exactly the rows the earlier definition gave (a test compares them on a
    random hierarchy with merged customers, moved links and rows for everyone). The functions `core.cutover_family_identities`
    and `core.cutover_window_expected_for` of the first version are gone (the scoped path is part of
    `core.cutover_refresh_apply`, which resolves each family's customers and identities once); the check that decides
    whether to recompute at all is a lighter test that may say yes when the answer is no and never the reverse. The
    per-commit threshold is 100 lock keys (item 46).
55. **Every change of a cut-over row takes one lock.** "The first row of a pair" and "the last row of a pair is gone"
    decide whether every uncovered identity and every record with no identity changes meaning (a full marker, a rebuild of
    the whole entity), and what to queue for a changed ticket or alert row reads `summary.day_state`. They were plain tests
    on the statement's snapshot, so two transactions that each delete one of the last two rows of a pair each saw the
    other's row, neither recorded anything, and the windows and the rollups stayed wrong; a transaction that inserted a row
    of a pair while another deleted its last row could lose the rebuild the same way. Now every statement that inserts,
    updates or deletes a row of `core.source_cutover` takes ONE exclusive, transaction-scoped advisory lock (class `CEM4`,
    1128615220, key 0) in a BEFORE STATEMENT trigger (`core.source_cutover_edit_lock`, function `core.cutover_edit_lock`)
    before the first row is touched, so before any row trigger. Everything that decides something runs after it: the row
    trigger `core.queue_rebuild`, including its `summary.day_state` read, and the three AFTER statement triggers, each query
    on a new snapshot (READ COMMITTED), so the second editor sees what the first committed. The lock is held to the end of
    the transaction. **Owner decision of 2026-11-30:** one lock replaces the per-pair locks of the G6 to M5 rounds, and
    cut-over edits wait for each other, date-only ones included (this reverses the goal of H2; a cut-over row is an
    administrator's change, not a bulk load). The per-pair design had to take its keys in an order that no row trigger can
    keep (a row trigger fires per row, before any statement trigger can sort the keys of the whole statement), which is why a
    re-point could deadlock with a multi-row `DELETE` (V2), and `core.queue_rebuild` read `summary.day_state` before the
    statement trigger's lock was granted, so a day that completed or was backfilled during the wait was missed and the
    rebuild of a re-pointed ticket or alert row was lost or started from the wrong day (V1). With one key there is nothing
    to order: two transactions that each do nothing but edit cut-over rows, at READ COMMITTED, cannot deadlock with each
    other on this lock (either can still be rolled back by a deadlock that a third transaction causes; item 55, limit 2),
    and nothing is read before it.

    Checked before relying on it (tests V3a, V1b, V3c in `round8_fixes.sql`): **(a)** the lock is held when every row
    trigger runs, for a plain `INSERT`, `UPDATE` and `DELETE`, a `MERGE` (the statement triggers of all its actions fire up
    front), `INSERT ... ON CONFLICT DO UPDATE` (the `INSERT` and the `UPDATE` statement triggers both fire up front) and
    data-modifying CTEs (a statement trigger fires before the first row of its node is processed); a mutation that moves the
    trigger to AFTER, and one that removes it, each fail tests. **(b)** An `UPDATE` or `DELETE` that waited behind a committed
    change of the same row finds the row version it was going to change superseded, and the executor re-reads the newest
    version (EvalPlanQual), tests the `WHERE` clause on it again and applies the change to it: the triggers see that version
    as `OLD`. A delete that waited behind a committed re-point deletes the re-pointed row and records its new pair; an
    update of a date that waited behind a re-point keeps the re-point; an update of a row that was deleted meanwhile finds
    nothing and records nothing. **(c)** All three foreign keys of the table have no action (`NO ACTION`), no foreign key
    points at it and no function writes it, so deleting a customer that has a cut-over row is refused by the foreign key and
    `core.merge_customer` leaves the rows as they are: no cascade can change a cut-over row outside a statement that took the
    lock. **(d)** The only paths that take `CEM2` before `CEM4` are `SET CONSTRAINTS ... IMMEDIATE` (tests only) and a call of
    `core.refresh_cutover_windows()` before the edit in the same transaction (the nightly job; it also holds the global key
    exclusively, 47): the commit-time refresh itself runs after every statement of the transaction, so it takes `CEM2` after
    `CEM4`. A transaction that does either and then edits a cut-over row can deadlock with an editor that holds `CEM4` and
    commits (detected, `40P01`; test V2, limit 2): do not. This is one example of the rule in item 55, limit 3.

    Outside READ COMMITTED the snapshot cannot move, so the tests (and the full recompute at commit, on the same old
    snapshot) could not see what the previous editor committed, and a full marker would not help (the recompute runs on the
    same old snapshot): the lock is not taken, and every statement that inserts, updates or deletes at least one row is
    refused by the AFTER statement trigger of its kind, `P0001`, "core.source_cutover must be changed in a READ COMMITTED
    transaction (this one is %)", for all four entities (revision 10, H1, L2, M3). A statement that changes no row passes at
    every level and records nothing; at READ COMMITTED it takes the lock even when it matches no row (the statement trigger
    cannot know). An `UPDATE` that moves a row to another pair or entity is a delete from one pair and an insert into the
    other; the row trigger of `core.queue_rebuild` and the statement triggers compare the old and the new row and read the
    pair tests after the lock. The update statement trigger reads the two transition tables once, in one pass, with a
    `FULL JOIN` on the id (a hash or merge join, never a nested loop: from a cached plan that the planner chose for small
    transition tables, a nested loop took 3.9 s for 10,000 rows after twenty small updates, V4).

    **Limits that remain (documented, not fixed; section 11.2).** This is the one statement of the deadlock limit; the
    draft comment, section 11.1, section 11.2 and the test files point here.

    1. **Retry.** Every transaction that edits cut-over rows must be ready to retry `40P01` (deadlock) and `55P03` (lock
       timeout): either can roll it back, at a statement or at `COMMIT`. No data is wrong afterwards; the transaction is
       simply repeated.
    2. **Two plain editors.** Two transactions that each do nothing but edit cut-over rows, at READ COMMITTED, cannot
       deadlock with each other on the edit lock. Either can still be rolled back by a deadlock that a third transaction
       causes, for example an edit that only queued behind it.
    3. **The rule.** If a transaction holds any lock before its cut-over edit, and another transaction that already holds
       the edit lock comes to wait for that lock, in its cut-over edit, in a later statement or at commit, the two
       deadlock. PostgreSQL detects it. Which one is rolled back depends on timing (whose `deadlock_timeout` fires first);
       it can be a merge.
    4. **Examples (not a complete list).** Earlier locks the edit itself can wait for: a cut-over row; a customer row
       locked by `core.merge_customer` (duplicate or survivor), a merge mark or a `DELETE`; a `source_system` row; `CEM2`
       at commit (`core.refresh_cutover_windows()` or `SET CONSTRAINTS ... IMMEDIATE` earlier in the transaction). Locks
       only a later statement of the other editor waits for: a re-parent, a link (proposed or confirmed) or an
       `identity_allocation` of a customer against that editor's later merge of the customer; a customer rename against
       its later rename. All were run by the reviewers and ended in `40P01`. (The suite pins the cut-over row and `CEM2`
       cases.)
    5. **Safe practice.** Make cut-over edits in a transaction of their own. Doing the edit first in a mixed transaction
       helps only if every editing transaction does the same.
    6. **Waiting is passed on.** An edit that waits (for example behind an open merge) holds the edit lock while it waits,
       so other edits queue behind it, and a transaction that holds other locks while it waits for the edit lock passes
       the wait on to whoever needs those locks.
    7. **`lock_timeout`.** The schema sets none on the edit lock or the commit path (the nightly refresh function keeps its
       own 5 s). A value set on the session applies to its statements and inside `COMMIT`: if the commit-time refresh
       waits longer, the `COMMIT` fails with `55P03` and the whole transaction is rolled back (run by the reviewer). To
       bound only the edit: `SET LOCAL lock_timeout = '5s'` before the edit and `SET LOCAL lock_timeout = 0` before
       `COMMIT`. Otherwise accept the rollback and retry.
    8. **Other limits.** A transaction left open after a cut-over edit holds the lock and blocks every other cut-over edit
       (`idle_in_transaction_session_timeout` ends it; the role can change that setting for its own session). A role that
       can connect can take the lock with `pg_advisory_xact_lock(1128615220, 0)` and hold it (S10). A day that completes
       after the statement queued its rebuild and before its transaction commits is not covered (the queue row is already
       written; the window existed before this lock).
    9. **Cost (W-P2, W-P3; the reviewer's measurements, not reproduced here).** Two cut-over edits never run side by side, so a
       bulk edit of many rows should be one statement. Date moves of one row each, 8 clients at once: 470 to 547 per second
       (15 to 17 ms each) with per-pair locks, 83 to 96 per second (84 to 97 ms each) with the one lock; one client 105 to 124
       and 113 to 126 per second. A full recompute holds the edit lock for 0.8 to 1.7 s. A statement that deletes many
       rows of a pair tests "is the last row of the pair gone" once per row, a scan of the table each time: about 190 ms for
       2,000 rows, 1.8 to 3.3 s for 10,000 rows, all under the one lock (older than the V round).
    10. **A refused statement can still wait and fail otherwise (W-E2).** A statement outside READ COMMITTED that the AFTER
        trigger will refuse takes no edit lock, but it can still wait for a row or a unique key that another transaction
        holds, and then fail with `40001`, `23505` or `40P01` instead of `P0001` (the waits predate this range).

## 6. Assumptions and open questions

**Assumed (stated because no numbers were given)**

| Assumption | Used for |
|---|---|
| Thousands of customers | Hierarchy, discovery and contract-status queries are small |
| Tickets: up to low tens of millions over the system's life | Unpartitioned ticket table |
| Alerts: about 2 million a year (about 5,500 a day), the owner's figure. Steps per alert are unknown; 10 is assumed, which is 20 million step rows a year | Yearly partitions, few indexes. Sizing is in section 11.3 |
| Refresh hourly, not real time | Summary tables rebuilt by job |
| One reporting currency (USD), some lines in others | Currency on every money row plus an exchange-rate table to USD (`fin.fx_rate.rate_to_usd`; USD itself has no row) |
| Infrastructure grants the app and loaders the table rights they need | Nothing in the schema runs with elevated rights. Writers of identity links and of customers with a parent need `SELECT` on `core.customer` and a column-level `GRANT UPDATE (created_at) ON core.customer`, because the link and hierarchy guards take `FOR KEY SHARE` on the customer row (5.2, item 48); without it the insert fails with "permission denied for table customer". No column is inert (an update of `created_at` fires the audit, `updated_at` and guard triggers and queues no rebuild or refresh) and the grant also allows `FOR UPDATE`, `FOR NO KEY UPDATE` and `FOR SHARE` row locks that can stall merges, links and renames: new only for writers of child customers (revision 9 already read the customer `FOR SHARE`, and PostgreSQL checks the same privilege for every row-lock strength, so link writers could already hold `FOR UPDATE`), accepted because infrastructure grants it only to trusted roles: `idle_in_transaction_session_timeout` (11.1) is user-settable and protects against accidents only (L3, M6, V5). Never grant table-level `UPDATE` for this, and revoke any wider `UPDATE` on `core.customer` from the roles whose only need is writing links or children (the callers of `core.merge_customer`, the stewards and the customer loaders keep theirs) |

**Open questions (the builder cannot settle these)**

The owner has answered the questions on alert volume, shared tenants, a bundle line of 1, the renewal link,
cut-over, who curates and load order. Those answers are in 5.1. Five are still open; question 5 was answered on
2026-12-01 and keeps its number.

1. **Which pairs of systems share customer IDs?** The owner will provide this later. The shared-key rules ship
   empty, and these rules drive discovery.
2. **Churn scoring.** The owner will define the method later. It stays in the later plans, and the risk tables
   stay as placeholders.
3. **Azure tier.** Not yet decided. The built-in pooler is not offered on the Burstable tier. Sign-in with
   the app's managed identity through the pooler should be tested on your server; I could not confirm it
   from documentation.
4. **Past quantities and rollups follow an identity's latest customer, not the customer it belonged to on
   that day.** That is right when a wrong match is corrected, but a divestiture would also move all past
   history to the new owner. Should the two cases be told apart?
5. **What makes a rejected row unique?** *Answered by the owner on 2026-12-01.* An open rejected row (not yet
   resolved, with a usable source key) is the same when it has the same source system, entity, source key and
   reason; the batch does not matter. A repeat adds no row: with a different, non-NULL payload the open row takes
   the newest payload and batch (its `rejected_at` stays the first-seen time; a missing payload, or JSON `null`, never replaces a
   stored one; a backfill only adds a reject that is absent), with the same payload no row version is written. A
   reject without a usable key (NULL, blank by Python's `strip()` rule, or longer than 2048 bytes) is always recorded. The counters
   (`rows_rejected`, `reject_ratio_24h`) still count every refused row. Enforced by the partial unique
   index `rejected_row_open_key_idx`, with `md5(reason)` because reasons are unbounded) and by the loader code,
   which asks whether the index exists and is valid and falls back to a plain insert only when it is not (dropped, or left
   invalid by a failed concurrent build). The index is part of the baseline, so a new database has it from the start.
6. **Should the audit logs be locked down?** Rows in `core.audit_log` and `fin.audit_log` can be edited or
   deleted one at a time by a role that owns them; only TRUNCATE is refused. Should the schema refuse that, or
   should infrastructure withhold the grants (section 11)?

## 7. Decision log

| Decision | Choice | Why |
|---|---|---|
| Primary keys | `bigint` identity everywhere; partitioned tables use (id, partition key) | Internal hub, IDs generated in the database |
| Public IDs | `customer.public_id` uuid only | The CEM customer ID is the one ID people quote outside the database |
| Money | `numeric` + `char(3)` currency on the same row; all in `fin` | No floats; a figure is meaningless without its currency |
| Reporting currency | USD (the owner, 2026-12-18). `fin.fx_rate.rate_to_usd` is the rate from a currency to USD on a date; the table refuses a USD row (`fx_rate_not_usd`): the rate of USD is 1 by definition | One currency to report in, and the column says which. No installation names another |
| Money precision | Amounts are `numeric(18,2)` (`total_amount`, `discount_amount`, cost entries); `unit_price` is `numeric(18,4)`; `rate_to_usd` is `numeric(18,8)`; the labor `hourly_rate` is `numeric(12,2)`. The precision is deliberate, not a default (the owner kept it, 2026-12-18) | Two decimals are what an invoice and a ledger hold, so a value with more decimals (12.345) is rounded half away from zero (12.35) on the way in; a unit price keeps four because it is multiplied by a quantity |
| Timestamps | `timestamptz`, stored UTC | Sources are in mixed zones |
| Calendar values | `date` for product terms, cost periods, snapshot days, validity. "Today" is the UTC day | These are days, not instants |
| Future local events | N/A | CEM records what happened; it schedules nothing |
| Enumerations | `text` + `CHECK` for sets that CEM's own code branches on (job status, `load_kind`, `allocation_method`, `amount_basis`, `key_format`, rebuild scopes, ...); lookup tables (code, name, attributes, foreign key) for every list an installation extends: normalized vocabularies, units, journey types, cost categories, source-system domains, team functions | Lookups carry attributes (open, live, won, rank) and are extended by rows. "Open" is read from the lookup, never hard-coded. The baseline seeds only rows that fit any installation; sample rows are the example seed pack (section 13.5) |
| Multi-tenancy | N/A | Single internal organization |
| Tenant enforcement | N/A | Access control is infrastructure's, outside this scope |
| Uniqueness | (source system, source key) on every sourced table; case-insensitive lookup index on identity keys, and an index on the lower-cased 18-character form for Salesforce IDs | Makes every load idempotent and any-ID lookup fast |
| Deletion | No deletes of sourced data; a vanished record gets `source_deleted_at` and stops counting | Offboarding checks need to see what a source used to hold |
| History / audit | `landing.source_record` keeps every changed version of record-type entities; `core.audit_log` and `fin.audit_log` record human-curated tables (`sku` and `assignee` only for their steward-owned columns, `identity_xref` only for manual evidence); identity links are dated | What the source said, and what a person decided, are separate histories |
| Concurrency | `version` on `customer` for steward edits; loaders upsert by natural key; two-key, transaction-scoped advisory locks of three classes: `CEM1` serializes the commit-time share check per identity (5 second timeout), `CEM2` the cut-over refresh at commit per account family and touched customer (no timeout on that path), `CEM4` the one edit lock of `core.source_cutover` (key 0: cut-over edits take turns). The customer row is read `FOR KEY SHARE` by a link or a re-parent and `FOR UPDATE` by the merge mark; no row is locked `FOR SHARE` | Only curated rows are user-edited. Without a lock, two concurrent commits could each pass the share check, and a merge mark and a new link could pass each other. A `FOR SHARE` row lock on the customer made an ordinary rename wait for a link and deadlocked two loaders, and an advisory lock per customer ran the shared lock table out of slots on a bulk load; `FOR KEY SHARE` does neither. Transaction-scoped locks are safe behind the pooler |
| Derived values | Normalized codes derived at load from `code_map`; summaries rebuilt per day with a completion marker; a rebuild queue filled by triggers, naming the identity to rebuild, and claimed by the job in one statement (`summary.claim_rebuild()`), with a read-only monitor view and a daily purge; a ticket's migration chain stored on the ticket by trigger; cut-over dates stored per identity and refreshed once per transaction at commit, for the account families the transaction touched | Reconciliation in section 11 |
| Cut-over dates | Stored per covered identity, on every pair of the entity, in `core.cutover_identity_window`; refreshed once per transaction at commit for the account families the transaction touched (everything for a change for everyone or one that alters the set of pairs, and for a transaction that needs more than 100 lock keys), with a nightly full call and a drift view as the safety net | Computed per query they cost about 0.6 s a call once 800 cut-over rows existed. Stored, one customer's 50 newest tickets take 3 to 11 ms with 4,000 per-family rows. Refreshing inline made a second session's link wait for another open transaction (3.0 s); at commit it does not wait. Recomputing every window at each commit cost 108 to 147 ms at 4,000 rows for one link; the touched families only cost 1 to 12 ms |
| Rebuild queue | One row per identity, customer or scope, forced to the writer's own transaction and immutable except for being marked processed; every insert, update and delete of a ticket, alert and service-target result queues; processed rows purged after 30 days | A rollup that cannot go stale quietly needs every change queued. The identity is named so the job rebuilds only what changed |
| Cut-over window table | Writable by every writer, no audit trigger; the drift view is monitored | A trigger cannot tell the refresh from a direct write without a session setting, and no guard may use one |
| Guards | State of the rows and triggers, never a session setting | Any session can set a custom setting, so a setting cannot authorize anything |
| Function search path | `search_path = pg_catalog, pg_temp` on every plpgsql and trigger function; names qualified. Inlined SQL functions have no SET clause and need no implicit cast | A function or operator planted in a schema on a caller's path must not win over a built-in. Write roles get no CREATE on any schema |
| Idempotency | Natural-key unique constraints; landing writes only when the payload hash changes; `submission_id` on cost entries | Retries, re-pulls and double submits cannot duplicate |
| Audit columns | `updated_at` by trigger, moved only by a real change (and not by "seen again") | A re-pull of unchanged rows must not look like a change |
| Partitioning | Yearly range on five tables; no default partitions; nothing dropped | High volume; a missing partition fails loudly. Yearly because the volume is about 2 million alerts a year |
| JSONB | `source_metrics`, `attributes`, landing `payload`, risk `drivers` | Schemaless and rarely filtered. Anything filtered on is a column |
| PII / secrets | No customer content or customer personal data. Staff names, usernames and emails on `assignee`. Money in `fin` | Owner's decision |

## 8. Entity diagram

```mermaid
erDiagram
  source_domain ||--o{ source_system : classifies
  source_system ||--o{ source_identity : registers
  source_system ||--o{ code_map : "translated by"
  source_system ||--o{ source_cutover : "legacy side of"
  source_system ||--o{ source_cutover : "successor side of"
  customer ||--o{ source_cutover : "cut over for"
  source_identity ||--o{ cutover_identity_window : "has dates in"
  source_system ||--o{ cutover_identity_window : "legacy side of"
  source_system ||--o{ cutover_identity_window : "successor side of"
  cutover_refresh_request {
    xid8 queued_xid
    bigint customer_id
  }
  cutover_refresh_xact {
    xid8 queued_xid
  }
  customer ||--o{ customer : "parent of"
  customer ||--o{ identity_link : "is linked by"
  source_identity ||--o{ identity_link : "links to"
  source_identity ||--o{ identity_allocation : "split by"
  customer ||--o{ identity_allocation : "receives a share"
  source_identity ||--o{ identity_xref : "references"

  product_family ||--o{ offering : contains
  offering ||--o{ sku_offering_map : "delivered by"
  offering ||--o{ product_map : "named as"
  sku ||--o{ sku_offering_map : "breaks down to"
  sku ||--o{ sku : "replaced by"
  source_identity ||--o{ deal : "signed"
  deal ||--o{ deal : "renewed by"
  deal ||--o{ deal : "has add-ons"
  deal ||--o{ sold_line : contains
  deal ||--o{ deal_offering_override : "steward decision"
  sku ||--o{ sold_line : "sold as"
  sold_line ||--o| sold_line_price : "priced (fin)"

  source_identity ||--o{ ticket : raises
  ticket ||--o{ ticket : "parent of"
  ticket ||--o| ticket : "migrated from"
  ticket ||--o{ ticket_sla_result : "judged by"
  sla_policy ||--o{ ticket_sla_result : applies
  team_function ||--o{ team : classifies
  team ||--o{ assignee : has
  assignee ||--o{ ticket : "assigned to"

  source_identity ||--o{ alert : receives
  ticket ||--o{ alert : "folds in"
  alert ||--o{ alert_step : "passes through"
  automation_job ||--o{ alert_step : runs
  automation_rule ||--o{ alert_step : evaluates
  automation_rule ||--o{ alert : decides

  measure_definition ||--o{ measure_daily : defines
  source_identity ||--o{ measure_daily : "measured for"
  source_identity ||--o{ health_finding : has
  ticket ||--o{ health_finding : handles

  source_identity ||--o{ journey_event : experiences
  customer ||--o{ customer_risk_daily : "scored in"
  risk_model ||--o{ customer_risk_daily : produces
  customer ||--o{ customer_offering_daily : "sold vs observed"
  source_identity ||--o{ ticket_daily : "rolled up in"
  source_identity ||--o{ alert_daily : "rolled up in"

  cost_category ||--o{ cost_entry : classifies
  customer ||--o{ cost_entry : "cost scoped to"
  team ||--o{ labor_rate : "costs per hour"
```

## 9. Schema definitions

The complete, runnable target-state schema is in
[2026-11-27-cem-schema-draft.sql](2026-11-27-cem-schema-draft.sql): 4 schemas, 63 tables (5 partitioned,
with 20 yearly partitions in a database created in 2026), 49 views, and 57 functions (the trigger functions
included) for lookup, sold quantity on a date, merge, yearly partition upkeep, statistics on partitioned tables,
the cut-over windows, the account families their refresh works on, the commit-time refresh itself and the edit lock of its triggers, ticket chains,
the rebuild queue, its claim and its purge, the immutability guards on keys and queue rows, row comparison (and the
test for a type with no equality operator) for the rebuild triggers, and Salesforce ID conversion. Each partitioned table has one partition per year from 2025
through the current year plus 2, which is current year + 2 - 2025 + 1 partitions, so 4 in 2026. The counts were read
from the catalog of a fresh PostgreSQL 17 database built from the file: tables are the ordinary and partitioned
tables of the four schemas that are not partitions; views are the views of those schemas; functions are the entries
in `pg_proc` of those schemas.

| Layer | Tables |
|---|---|
| `landing` | `feed`, `load_batch`, `source_cursor`, `source_record_current`, `source_record`, `rejected_row` |
| `core` — sources, normalization | `source_domain`, `source_system`, `source_cutover`, `cutover_identity_window`, `cutover_refresh_request`, `cutover_refresh_xact`, `shared_key_rule`, `norm_status`, `norm_identity_status`, `norm_deal_stage`, `norm_severity`, `norm_priority`, `norm_class`, `code_map`, `audit_log` |
| `core` — identity | `customer`, `source_identity`, `identity_xref`, `identity_link`, `identity_allocation` |
| `core` — people | `team_function`, `team`, `assignee` |
| `core` — catalog | `unit`, `unit_conversion`, `product_family`, `offering`, `sku`, `sku_offering_map`, `product_map` |
| `core` — deals | `deal`, `sold_line`, `deal_offering_override` |
| `core` — tickets | `ticket`, `sla_policy`, `ticket_sla_result` |
| `core` — automation | `automation_job`, `automation_rule`, `alert`, `alert_step` |
| `core` — health and telemetry | `measure_definition`, `measure_daily`, `health_finding` |
| `core` — journey and risk | `journey_event_type`, `journey_event`, `risk_model` |
| `fin` | `sold_line_price`, `fx_rate`, `cost_category`, `labor_rate`, `cost_entry`, `audit_log` |
| `summary` | `ticket_daily`, `alert_daily`, `alert_step_daily`, `customer_offering_daily`, `customer_risk_daily`, `day_state`, `rebuild_queue` |

**The views and functions that answer the headline questions**

| Question | Object |
|---|---|
| Find a customer by any ID | `core.lookup_by_any_id(text)` |
| Which records belong together | `core.v_identity_component`, `core.v_link_suggestion`. Identities with more than 25 edges are left out and listed in `core.v_identity_hub` |
| What is not matched or mapped yet | `core.v_unmatched_identity`, `core.v_unmapped_sku`, `core.v_unmapped_product`, `core.v_deal_review` (reasons: `bundle_and_lines_differ`, `several_bundles_cover_offering`, `unit_disagreement`, `no_mapping_in_force`, `no_start_date`, `ends_before_start`) |
| What did each account hold on a date | `core.sold_quantity_as_of(date)`, which uses `core.sold_line_offering_as_of(date)` |
| How does each deal break down | `core.v_deal_offering` (with the three review flags and `ends_before_start`); lines broken down by offering in `core.v_sold_line_offering` |
| Who is in term, out of compliance, needs a stage mapped, due for offboarding, renewed | `core.v_contract` (per contract), `core.v_family_contract_status` (per family), `core.v_offboarding_due`. Add-ons whose parent deal is missing, deleted or not won: `core.v_deal_unattached` |
| Is an offboarded customer still live anywhere | `core.v_offboarding_gap`, `core.v_offboarding_suspect` |
| Which tickets count | `core.v_ticket_effective` (service-target results of those tickets in `core.v_ticket_sla_effective`); audit mode and cut-over shadows in `core.v_ticket_audit_mode`; every ticket with a live flag in `core.v_ticket_live`; the live ticket that stands for each migration chain, for bulk readers, in `core.v_ticket_chain_head` |
| Which alerts and findings count after a cut-over | `core.v_alert_effective` (with the effective ticket of the linked ticket's chain), `core.v_health_finding_effective`; records still written to the old system after cut-over in `core.v_after_cutover_record`. The dates are stored in `core.cutover_identity_window` (`core.v_cutover_default` carries the dates for records no customer row covers) and shown for reading in `core.v_cutover_window`; `core.v_cutover_window_drift` lists any disagreement with a fresh computation and must be empty |
| How is a shared identity split | `core.identity_allocation`; totals split by share in `summary.v_ticket_daily_allocated` and `summary.v_alert_daily_allocated`; problems in `core.v_allocation_issue` |
| What work waits for the rollup job | `summary.v_rebuild_pending` (a read-only monitor); a rebuild job claims work with `summary.claim_rebuild(text[])` for its own scopes (the zero-argument form claims the rollup's rows too); `summary.purge_rebuild_queue()` deletes processed rows |
| Which SKU a line really maps through | `core.v_sku_chain` (each SKU with the SKUs that replaced it), used by `core.v_sold_line_offering` |
| Who is over their purchased quantity | `summary.v_current_overage` |
| Which feeds are late or unhealthy | `landing.v_late_feed`, `landing.v_feed_health` (run history by day in `landing.v_feed_run_daily`) |
| Is anything stale or missing | `summary.v_missing_day` (missing days only: days with no `complete` row; a summary never built shows once, with no day; a day whose rebuild failed stays `complete` and is not listed, find it with `status = 'building' OR completed_at IS NULL`), `core.v_partition_horizon` (contiguous years of partitions ahead; a partitioned table with none shows 0), `core.v_alert_missing_ticket`, `core.v_ticket_quality_issue` |

**How a new source system is added**

1. Insert a `source_system` row (and set the old system's successor if it replaces one).
2. Insert `code_map` rows translating its statuses, severities, priorities and classes.
3. Insert `shared_key_rule` rows if it uses another system's customer IDs (mark `key_is_salesforce_id` if they are Salesforce IDs).
4. Insert `sla_policy` rows for its service targets, and `measure_definition` rows if it produces measures.
5. Insert a `feed` row for each entity it will load, with its expected interval and when it counts as late.
6. Write its loader to land records, record any references to other systems' IDs in `identity_xref`, and
   upsert into the existing `core` tables.
7. When customers move from the old system to the new one, insert `source_cutover` rows: one per customer
   (it covers the customer's whole family), or one for everyone. Until a customer has a row, the new
   system's records for it are shadows.

No new tables are needed unless the source brings a new *kind* of thing.

## 10. Index ↔ query map

| Query | Served by |
|---|---|
| Look up any source ID (Salesforce IDs in 18-character form with case ignored, others case-insensitive) | `source_identity_key_idx (lower(source_key))` and `source_identity_sfkey_idx (lower(core.sf_id18(source_key)))`. 13 ms against 5,000 customers and 20,000 identities |
| Open queue rows of the same identity or customer in this transaction (rebuild dedupe) | `rebuild_queue_identity_idx`, `rebuild_queue_customer_idx` |
| An unprocessed row of one scope that this transaction already queued from an earlier or equal day (the ticket, alert and cut-over probe) | `rebuild_queue_scope_day_idx` |
| All identities for a customer | `identity_link_customer_idx` |
| Current or last customer for an identity | `identity_link_identity_idx`; the exclusion constraint's index |
| One open proposal per identity and customer (a retried load) | `identity_link_open_proposal_uq` |
| Follow references between identities | `identity_xref_ref_idx`; the unique key on `identity_xref` |
| References waiting for their target record | `identity_xref_unresolved_idx` |
| Suggest matches by similar name | `source_identity_name_trgm_idx`, `customer_name_trgm_idx` |
| Steward queue of proposed links, best first | `identity_link_queue_idx` |
| Children of a customer; hierarchy walk | `customer_parent_idx` |
| Offboarded customers | `customer_lifecycle_idx` |
| A customer's deals | `deal_identity_idx (source_identity_id, close_date)` |
| The renewal of a deal; the add-ons attached to a deal | `deal_renews_idx`; `deal_parent_idx` |
| The shares of one identity; the identities allocated to a customer | `identity_allocation_identity_idx`; `identity_allocation_customer_idx` |
| One refresh request per transaction and customer (a customer of NULL is the full marker) | `core.cutover_refresh_request` unique key (`queued_xid`, `customer_id`), `NULLS NOT DISTINCT` |
| One commit-time firing per transaction | `core.cutover_refresh_xact` primary key `queued_xid`; the deferred constraint trigger is on that table, armed once per transaction by a statement trigger on the request table |
| Cut-over rows of a customer or system pair | `source_cutover_customer_idx`, `source_cutover_successor_idx`; the unique key leads with the legacy system |
| Stored cut-over dates of an identity | `cutover_identity_window_identity_idx (source_identity_id, entity)`; the primary key leads with the entity |
| Lines of a deal | `sold_line_deal_idx` |
| Lines in force on a date | `sold_line_term_idx (end_date, start_date)` |
| Lines sold under a SKU | `sold_line_sku_idx` |
| Mapping in force for a SKU on a date | `sku_offering_map` exclusion index (leads with `sku_id`) |
| Unmapped product text | `product_map_unmapped_idx` |
| A customer's tickets, newest first (paged) | `ticket_identity_opened_idx (source_identity_id, opened_at DESC, ticket_id DESC)`, on `core.ticket`; the migrated (chained) ones through `ticket_chain_identity_idx`, the same columns `WHERE chain_depth > 0` |
| Open tickets by severity | `ticket_status_idx (norm_status, norm_severity, opened_at)` |
| Find a ticket by the number people quote | `ticket_number_idx (lower(source_number))` |
| Children of a ticket | `ticket_parent_idx` |
| Successor of a legacy ticket | `ticket_migrated_from_uq` |
| Later hops of a migration chain, found by its root (the root itself by primary key) | `ticket_chain_idx` (only rows with depth above 0, about one ticket in ten) |
| Audit-mode tickets | `ticket_audit_mode_idx` |
| Daily rollup: opened / resolved / changed in a day | `ticket_opened_idx`, `ticket_resolved_idx`, `ticket_updated_idx` |
| Daily rollup of alerts, steps, journey events and landing records: one day of a year-sized partition | `alert_received_brin`, `alert_step_received_brin`, `journey_event_occurred_brin`, `source_record_received_brin` (BRIN indexes on the time column) |
| Workload by assignee, team, offering | `ticket_assignee_idx`, `ticket_team_idx`, `ticket_offering_idx` |
| Service-target results per policy | `ticket_sla_result_policy_idx` |
| A customer's alerts in a period | `alert_identity_idx` |
| Alerts folded into a ticket | `alert_ticket_idx` |
| Which rules decide the most alerts | `alert_rule_idx` |
| Alerts still undecided | `alert_pending_idx` |
| Alerts handed to a person with no ticket yet | `alert_no_ticket_idx` |
| Steps of one alert | `alert_step` unique key `(alert_id, alert_received_at, step_seq)` |
| Job reliability, rule match rates over time | `alert_step_daily_job_idx`, `alert_step_daily_rule_idx` |
| A customer's measure history | `measure_daily` unique key (leads with `source_identity_id, measure_id`) |
| One measure across all customers for a day | `measure_daily_measure_idx` |
| Open health findings by severity | `health_finding_status_idx` |
| Findings with no ticket; findings for a ticket | `health_finding_ticket_idx` |
| A customer's journey timeline | `journey_event_identity_idx` |
| Riskiest customers today; one customer's risk trend | `customer_risk_daily_rank_idx`, `customer_risk_daily_customer_idx` |
| Current overages for sales | `customer_offering_daily_overage_idx` + `day_state` |
| A customer's ticket and alert totals over time | `ticket_daily_identity_idx`, `alert_daily_identity_idx` |
| Command-center totals for a date range | Unique keys of `ticket_daily` and `alert_daily` (lead with `activity_date`) |
| Costs for a period, by customer, team, category | `cost_entry_period_idx`, `cost_entry_customer_idx`, `cost_entry_team_idx`, `cost_entry_category_idx` |
| Has this source record changed | `landing.source_record_current` primary key (one probe) |
| Version history of a source record | `source_record_key_idx` |
| Loader rejects awaiting attention | `rejected_row_open_idx` |
| Is this reject already open (one open reject per source key and reason) | `rejected_row_open_key_idx` (unique, partial: open rows with a non-blank key of at most 2048 bytes, blank as Python's `strip()` says) |
| Last success of a feed (feed health) | `load_batch_success_idx` |
| Rebuild work waiting | `rebuild_queue_open_idx` |
| Processed queue rows to purge, oldest first | `rebuild_queue_done_idx` |
| Who changed this mapping or link | `audit_log_row_idx` |

Three notes for whoever writes the queries:

- `core.v_ticket_effective` reads the stored chain, so a filter on `source_identity_id` goes through
  `ticket_identity_opened_idx`: one customer's tickets with `LIMIT 50` took about 2 ms over 2 million tickets.
  The whole view, with the chain columns, took about 2.0 to 2.1 s. With 4,000 per-family cut-over rows the same
  two queries took 3 to 11 ms and 1.96 to 2.64 s (13.1). A query on a partitioned table
  must carry a time range, so the planner reads one partition, not all of them.
- The alert and child-ticket lookups of a chain's live ticket probe per row through `ticket_chain_idx` and the
  primary key. A join to `core.v_ticket_chain_head` made the planner hash the whole view (1.4 to 3.9 s for one
  customer), so that view is for bulk readers such as the summary job.
- `core.alert_step` has no per-job or per-rule index on purpose. It is the highest-volume table; those
  questions are answered from `summary.alert_step_daily`.

## 11. Rules the database cannot enforce

| Rule | Enforced by |
|---|---|
| Normalized codes on a row match the current `code_map` | Loader at write time; a re-derive job after any `code_map` change |
| An alert is unique per (system, key) across years | The database enforces (system, key, received time). Loaders must carry the original received time on every event |
| Loaders do not overwrite steward-owned columns | Loader upserts must leave out `sku.is_ignored`, `sku.replaced_by_sku_id`, `assignee.team_id`, and the override columns on `customer`. `customer.parent_override_origin` is a plain column: only `merge_customer()` writes `merge`, and a `merge` written by anything else only makes an override give way to Salesforce. The audit on `sku` and `assignee` covers only the steward-owned columns (an insert that sets one too) and deletes, so a loader's refresh of the other columns is not audited |
| Loaders propose links; people confirm them | Loader convention: insert links as `proposed`, except where a shared-key rule makes the match certain |
| Unchanged rows are not rewritten | Loader upserts use `ON CONFLICT … DO UPDATE … WHERE` the incoming row differs. The trigger only protects `updated_at`; the write itself still costs |
| A row for a year with no partition is recorded, not lost | Loaders check the partition range (or use a savepoint per row) and write misfits to `landing.rejected_row`. One bad timestamp otherwise fails the whole batch |
| Summary rows equal what `core` would produce | The job rebuilds a day in one transaction and marks it complete in `day_state`. `summary.v_missing_day` lists missing days only (no `complete` row) and any summary never built; a day whose rebuild failed stays `complete` with its earlier rows and a NULL `completed_at` (waiting for a retry, found with `status = 'building' OR completed_at IS NULL`); a missing day is not a zero day |
| Queued rebuilds are processed | A SQL rollup job (not `cem summary rollup`, which owns the six day scopes and marks only the rows it read) calls `summary.claim_rebuild()`, which in one statement marks every unprocessed row processed and returns one row per scope and target (an identity, a customer or none) with the earliest day and a row count. The job rebuilds from what it returns, in the same transaction, so a failed run rolls the claim back. It must handle all six day scopes (`ticket_day`, `ticket_noid_day`, `ticket_all_day` and the three alert ones) and must rebuild the day it is building, because an insert dated today queues too. A row for every identity (`ticket_all_day`, `alert_all_day`) supersedes the `*_day` and `*_noid_day` rows of the same entity whose `from_day` is not earlier than its own, and the job may drop them (5.2, item 49). A change made while a rebuild is running is queued as its own row. Within a transaction the same identity or scope is queued once for the same or a later start day. No trigger looks at another transaction's rows, because a skip based on one would lose a change if the job claimed that row before the writer committed. `summary.v_rebuild_pending` only shows what waits. The queue grows by about one row per identity per load statement: a 10,000-row load across 5,000 identities queues about 5,000 rows. Processed rows stay until `summary.purge_rebuild_queue()` deletes them, so it must run daily |
| Rollups find the days that changed | Every insert, update and delete of an alert, a ticket or a service-target result queues a rebuild of its identity from the earliest day it can change, so the job needs no trailing window and `core.alert` needs no index on `updated_at`. An update queues only when a column outside the housekeeping lists changed (5.2, item 42) |
| A writer cannot plant queue or refresh requests | A trigger on `summary.rebuild_queue`, one on `core.cutover_refresh_request` and one on `core.cutover_refresh_xact` set the key to the writer's own transaction on insert, and the first also clears `processed_at`. After that no row can change: a queue row only goes from unprocessed to processed (SQLSTATE 23000 for any other change, `ON CONFLICT DO UPDATE` included), and a refresh request is never updated (23001). So a writer cannot make another transaction skip its queuing or its refresh. A test that needs an old processed row sets an old `processed_at` when it first marks the row (allowed); disabling `rebuild_queue_refuse_update` as the table owner is needed only to re-date a row that is already processed or to change `queued_xid`. Because marking a row processed is the one change a trigger permits, infrastructure must grant `UPDATE` and `DELETE` on `summary.rebuild_queue` only to the rollup-job role and give writers `INSERT` alone: a writer that could mark rows processed could suppress other transactions' rebuilds |
| The audit logs keep every row | Only TRUNCATE is refused. Rows can still be deleted or changed one at a time by a role that owns the tables, so infrastructure should withhold update and delete rights on both audit logs (open question 6) |
| A `merge` parent override gives way to Salesforce | The hierarchy trigger drops it when `source_parent_customer_id` changes. A steward's override stays |
| Salesforce IDs are recognised in `lookup_by_any_id` | By the source system code `salesforce`. A Salesforce system under another code would be matched case-insensitively |
| Only won deals from the right Salesforce object are loaded as sold lines | Loader design |
| Only one measure is the overage basis for an offering on a date | Validity dates on `measure_definition`; the rollup job picks the measure valid that day |
| Service-target matching resolves merged customers and breaks ties the same way everywhere | The evaluation job: highest precedence, then lowest policy ID |
| Content and customers' personal data never reach CEM | Each loader strips them before landing; reviewed per source |
| Hierarchy and merge loops under two simultaneous edits | Triggers cover one editor at a time; steward edits are rare and use the `version` column |
| Every run of every feed has a `load_batch` row, including a failed one and the streams that skip landing | Loader design. A run with no row is invisible: feed health would call the feed late or never loaded, or miss a failure |
| Next years' partitions exist | A daily `pg_cron` call to `core.ensure_year_partitions(table, current year, 3)`, one statement per table, as the table owner. A year that fails is named in a warning and the call returns the number of partitions made, so the call itself does not fail. Alert when `core.v_partition_horizon.below_minimum` is true (fewer than 2 contiguous years ahead; a partitioned table with no partitions shows 0) |
| Every query on a partitioned table carries a time range | App and report convention. Without a range the planner reads every partition |
| Cut-over rows say what really happened | A steward sets them. The database then applies them to ticket, alert and finding counts through the stored dates (next row). For measures the summary job must read `core.source_cutover` itself, because no view picks the measure in force |
| The stored cut-over dates match the cut-over rows | Statement triggers on `core.source_cutover`, `core.identity_link` and `core.customer` record in `core.cutover_refresh_request` which customers the transaction touched (or a full marker). A deferred constraint trigger, `core.cutover_refresh_at_commit`, runs the refresh once at commit, however many customers were recorded (the trigger sits on `core.cutover_refresh_xact`, one row per transaction), for the account families of those customers (everything for a full marker or when more than 100 lock keys would be needed), taking its advisory locks first (class `CEM2`: key 0 shared for a scoped refresh and exclusive for a full one, then one key per family root and per touched customer, exclusive, in ascending order) and only then asking whether any cut-over row or stored window applies to those families. Whether a system pair has any cut-over row left is decided under ONE lock for every cut-over edit (class `CEM4`, key 0, exclusive, taken by a BEFORE STATEMENT trigger before any row trigger runs and held to the end of the transaction) by a test that starts after the lock is held, so two sessions that delete the last two rows of a pair cannot each see the other's row, and edits of cut-over rows wait for each other (5.2, item 55). The schema sets no lock timeout on this path (a value a session sets applies inside `COMMIT` too: item 55, limit 7); a deadlock between committers is detected (40P01) and the transaction can be retried. A transaction refreshes once, so a bulk load or `merge_customer` costs one refresh. A read inside a transaction sees the windows as of the last commit. Never use `SET CONSTRAINTS ALL IMMEDIATE` outside tests: it runs the refresh mid-transaction and keeps the locks until the end. Batch link changes into one transaction. A nightly call of `core.refresh_cutover_windows()` (full recompute, 5 second lock timeout) is the safety net, and `core.v_cutover_window_drift` must be empty: alert on any row. Run `ANALYZE core.cutover_identity_window` after bulk cut-over changes: with stale statistics one query took 11 s instead of 0.2 s in testing |
| The commit-time refresh sees other sessions' committed rows | It needs READ COMMITTED, the default. Every change of a cut-over row (insert, delete and every update that matches a row, whatever column it sets, a `note` too; a statement that matches no row passes), the allocation share check and the merge mark refuse any other level. A link or hierarchy write at another level is allowed and can leave drift until the nightly refresh when it races another coverage commit, so the `core.v_cutover_window_drift` alert is mandatory |
| Nobody forges a cut-over window | Not enforced. `core.cutover_identity_window` is writable by every role that writes `core` and has no audit trigger. A forged row drops or keeps records until the nightly full refresh repairs it (a commit refreshes only the families it touched). The alert on any row of `core.v_cutover_window_drift` is mandatory; it is the only check |
| Nobody holds a CEM advisory lock to stall writers | Not enforceable: any role that can connect can take an advisory lock. The CEM locks are two-key, transaction-scoped locks of three classes: `CEM1` (1128615217) the allocation share check, `CEM2` (1128615218) the cut-over refresh, `CEM4` (1128615220) the one edit lock of the cut-over triggers, key 0 (`CEM3`, 1128615219, the customer lock of the first version of revision 10, is retired: links, re-parenting and the merge mark lock the customer row instead). The share check and the nightly refresh set a 5 second lock timeout; the schema sets none on the commit-time refresh and the edit lock, so a lock someone holds on those keys can stall writers until its holder ends (a role that can connect can take `CEM4` key 0 with `pg_advisory_xact_lock(1128615220, 0)` and stop every cut-over edit: the exposure of S10, accepted). Application roles should have `idle_in_transaction_session_timeout` set (11.1). Infrastructure should grant connect only to roles it trusts. All of them are released at commit or rollback, so they are safe behind PgBouncer in transaction mode |
| Loaders take `finished_at` from the database clock | `landing.load_batch` refuses a `finished_at` earlier than `started_at`, so a loader that stamps it from its own clock can be refused when the clocks differ |
| Identities that are hubs (more than 25 edges) are linked correctly | Discovery skips them. A steward links them by hand from `core.v_identity_hub` |
| Allocation shares describe real usage | A steward decides them. The database checks, under READ COMMITTED only, that shares add up to at most 1 (1.00001 or less counts as 1) and `core.v_allocation_issue` lists shares that do not add up to 1 or that name a customer outside the linked family |
| The audit actor is the real person | The app sets `cem.actor` per transaction. `db_user` records the database login as a second witness |
| Access to money is restricted | Infrastructure, outside this scope. If table rights are restricted by role, the audit and cost triggers run as the caller and need insert rights on the audit tables |
| A source URL is safe to show | Every URL column accepts only NULL or an address starting `http://` or `https://`. Loaders store NULL for any other scheme. The app URL-encodes `source_key` when it fills `source_system.record_url_template` |
| A function cannot be hijacked through the search path | Every plpgsql and trigger function sets `search_path = pg_catalog, pg_temp` and qualifies its names; inlineable SQL functions have no SET clause and use no operator or call that needs an implicit cast (typed literals or `OPERATOR(pg_catalog.x)`), which holds when `pg_catalog` is searched first (the default); `core.deal_quantity` holds whatever the path, because every operator in it is schema-qualified. `core.sf_id18` is unpinned because it is an index expression and needs no cast. Infrastructure must not give write roles CREATE on any schema |
| A retried load, or a re-read bad item, does not record an open rejected row twice | One open row per source system, entity, source key and reason (the owner's answer to open question 5, 2026-12-01): the unique index `rejected_row_open_key_idx` and the loader's upsert on it. A reject without a usable key is always recorded. The counters still count every refused row. The loader needs `SELECT`, `INSERT` and `UPDATE (payload, load_batch_id)` on `landing.rejected_row` |

### 11.1 Operations: scheduled jobs and connection settings

Scheduled jobs (infrastructure sets them up; the schema supplies what they call):

| Job | When | Notes |
|---|---|---|
| `core.ensure_year_partitions(table, current year, 3)` | Once a day, one statement per table (five statements), as the table owner | Each statement is its own transaction, so one table's failure does not hide another's. A year that fails is named in a warning and the call still returns the number of partitions made. The alarm is `core.v_partition_horizon.below_minimum`, which a monitor must watch |
| `core.analyze_partitioned_parents()` | Nightly | Autovacuum analyzes partitions but never a partitioned parent, so without this the planner has no statistics for queries through the parent |
| Summary jobs | As needed, at least hourly | Call `summary.claim_rebuild(text[])` for your own scopes (never the zero-argument form while `cem summary rollup` runs) and rebuild from the rows it returns (one row per scope and target), in the same transaction as the claim, so a failed run rolls the claim back. Handle all six day scopes and rebuild the day being built; a row for every identity supersedes the single-identity and no-identity rows of its entity from the same day (5.2, item 49). `summary.v_rebuild_pending` is a read-only monitor. For measures, apply `core.source_cutover` |
| `summary.purge_rebuild_queue()` | Once a day | Deletes processed queue rows older than 30 days (the argument `p_keep`). Unprocessed rows are never deleted. Without it the queue grows for ever |
| `core.refresh_cutover_windows()` | Nightly | Safety net for the stored cut-over dates: a full recompute under the global lock, which waits at most 5 seconds. The normal refresh runs at commit, for the families a transaction touched |
| Drift monitor on `core.v_cutover_window_drift` | A standing alert | Alert on any row. The window table has no audit trigger, so this is the only check on it |
| `ANALYZE core.cutover_identity_window` | After bulk cut-over changes | With stale statistics one query took 11 s instead of 0.2 s in testing |

Connection settings that infrastructure must apply:

- **The built-in pooler runs in transaction mode and every advisory lock is transaction-scoped.** The schema takes only
  `pg_advisory_xact_lock` and its shared form, which release at commit or rollback, so no lock can leak into another
  client's session behind PgBouncer. The app sets `cem.actor` per transaction, not per session.
- **Loaders and the app write link and hierarchy changes in batches**, one transaction for many changes, and retry a
  transaction that fails with 40P01. They never run `SET CONSTRAINTS ALL IMMEDIATE` outside tests (section 11, the cut-over
  refresh row), and write multi-row statements to ticket and alert tables (5.2, item 51).
- **`idle_in_transaction_session_timeout`** (for example 60 seconds) for the application and loader roles. The schema
  sets no `lock_timeout` on the commit-time refresh, so a session that is left idle inside a transaction that holds a CEM lock (after
  `SET CONSTRAINTS ALL IMMEDIATE`, or after a cut-over edit, which holds the `CEM4` edit lock to the end of the transaction) would stall every writer that needs the
  same key, and every other cut-over edit; the timeout ends it (a role can change it for its own session, so it protects against accidents only).
- **`lock_timeout` and cut-over edits** (5.2, item 55, limits 1, 5 and 7): retry `40P01` and `55P03`, and make cut-over edits
  in a transaction of their own. The schema sets no `lock_timeout` on the edit lock or the commit path; a value set on the session
  applies inside `COMMIT` too and rolls the whole transaction back with `55P03` if the commit-time refresh waits longer. To bound only the
  edit: `SET LOCAL lock_timeout = '5s'` before it and `SET LOCAL lock_timeout = 0` before `COMMIT`. Otherwise accept the rollback and retry.
- **Time zone is UTC** in the connection string or on the role. A driver that sends its own time zone has
  every write refused by the UTC guard. The DateStyle must be exactly ISO, MDY.
- **`plan_cache_mode = force_custom_plan`** for the app and reporting roles. Custom plans let the planner prune
  partitions and push filters into the views using the actual values.
- **Every query on a partitioned table carries a time range**, as the app and reports are written.
- **`jit = off`** (or a higher `jit_above_cost`) for the app and reporting roles. JIT added 3 to 4 s to one-customer
  queries on the ticket and alert views in testing.

### 11.2 Kept on purpose

| Item | Why it stays |
|---|---|
| The `alert_step` to `alert` foreign key | It measured 6 times the load cost of a table without it. At 20 million steps a year that is immaterial, and the integrity is worth it. Revisit above a few million steps a day |
| Ticket updates are not HOT | `updated_at` is indexed for the incremental rollups, so an update writes new index entries. Acceptable at this volume |
| `core.lookup_by_any_id` grows with the number of links | The review measured 28 ms at 30,000 links. On the revision 7 data (44,000 links) one lookup took 21 to 22 ms. The cost follows the links of the customer found |
| No fillfactor on alert partitions | Revision 6 left 15% free on alert partitions. Disposition updates were measured and are never HOT, so it bought nothing. Removed |
| Queue triggers add cost to every write | Past-dated ticket inserts took 28 s per million (35 to 40 s before the fixes of revision 9) and alert inserts 17 s per million (14 to 16 s before). 100,000 status updates took 2.5 s in one statement (2.9 s before) and 3.5 s in 1,000 transactions (3.3 s before). A one-row statement costs about 0.2 to 1.3 ms in the reviewers' measurements: the comparison is built again when a trigger fires, because no cache of it is safe against a planted object. A statement that touches no row now returns at once (0.005 to 0.01 ms, down from 0.1 to 0.25 ms), and a statement that changes rows costs 0.03 to 0.16 ms more than before. Loaders should write multi-row statements. The cost buys rollups that cannot go stale quietly |
| A commit recomputes all windows when a change is for everyone or alters the set of system pairs, or needs more than 100 lock keys | The refresh is scoped to the touched families otherwise (5.2, item 46). The full recompute holds the global lock exclusively, so it waits for every scoped refresh in flight; it is paid once per transaction. A large load takes it by design, so that one advisory lock per family or customer cannot exhaust the lock table |
| The commit-time refresh takes its locks before asking whether anything is covered | A check made before the locks would reopen the race between the first cut-over row and a link change. The price is that every commit that touches a customer takes the family locks. Decided by the schema owner's session and accepted |
| The schema sets no lock timeout on the edit lock or the commit-time refresh | A timeout there would roll back the business transaction at `COMMIT`, and so does a `lock_timeout` a session sets itself (5.2, item 55, limit 7). Deadlocks are detected (40P01) and the transaction can be retried |
| Edits of cut-over rows take turns (one lock, `CEM4` key 0) | Owner decision of the V round: every statement that inserts, updates or deletes a cut-over row takes one transaction-scoped lock before any row trigger runs, so a date-only move waits for another editor's open transaction too (the per-pair design let writers of different pairs, and date moves, run side by side, and could deadlock a re-point against a multi-row `DELETE`: V2). A cut-over row is an administrator's change, not a bulk load; bulk edits should be one statement (5.2, item 55). Cost: with 8 clients one-row date moves went from 470 to 547 per second to 83 to 96 per second, a full recompute holds the lock 0.8 to 1.7 s, and a multi-row `DELETE` pays a scan per row for the "last row of the pair" test (about 190 ms for 2,000 rows, 1.8 to 3.3 s for 10,000; the reviewer's measurements, W-P2, W-P3) |
| Deadlocks that remain around the edit lock (V2, W1, X) | Every transaction that edits cut-over rows must be ready to retry `40P01` and `55P03`; no data is wrong afterwards. The rule, its examples and the safe practice are in 5.2, item 55, limits 1 to 7 |
| A transaction left open after a cut-over edit, or an edit blocked behind an open merge, blocks every other cut-over edit; waits spread (W-P1) | The lock is held to the end of the transaction, and an edit that is blocked while it waits (behind an open merge, for instance) already holds the edit lock, so unrelated cut-over edits stall behind a transaction that never edited a cut-over row; a transaction that holds customer row locks or `CEM2` and waits for the edit lock passes the wait on to link, hierarchy and merge writers (5.2, item 55, limit 6). `idle_in_transaction_session_timeout` ends such a session, but a role can change it for its own session, and a role that can connect can take `pg_advisory_xact_lock(1128615220, 0)` itself (S10): the exposure is accepted and rests on granting connect to trusted roles |
| A day that completes after a statement queued its rebuild and before its transaction commits | The statement read `summary.day_state` after the lock, but the queue row it wrote does not follow a later change of the day state in the same open transaction. The window existed before the one-lock design and is not closed by it |
| A window for every identity of a covered customer, on every pair | A record can carry an identity of another system and must follow its customer's phased cut-over (5.2, item 41). Keeping windows only for the pair's own systems was tried and reverted. The price is a larger window table and drift view |
| No audit trigger on `core.cutover_identity_window` | A trigger cannot tell the refresh from a direct write without a session setting (5.2, item 44). The drift view is monitored instead |
| A link or hierarchy write outside READ COMMITTED may leave cut-over drift | Documented only (5.2, item 43): it can happen only when the write races another coverage commit, and the nightly full refresh repairs it; every `INSERT`, `DELETE` and `UPDATE` that matches a cut-over row outside READ COMMITTED is refused (L2, M3) |
| `core.sf_id18` is unpinned | It is an index expression, so it cannot carry a SET clause, and its body needs no implicit cast |
| Alert and child-ticket lookups probe per row instead of joining the chain-head view | The join made the planner hash the whole view: 1.4 to 3.9 s for one customer. The probe through `ticket_chain_idx` and the primary key is fast. `core.v_ticket_chain_head` stays for bulk readers |
| `sku` and `assignee` are audited only for their steward-owned columns | People decide those columns. A loader refreshes the others on every load, and auditing that would fill the log with changes nobody made by hand |

### 11.3 Size projection

From the reviewer's measured bytes per row: an alert takes 331 bytes with its indexes and a step 182 bytes. At
2 million alerts and 20 million steps a year (10 steps per alert, assumed):

| | Per year | At ten years |
|---|---|---|
| `core.alert` (2,000,000 x 331 bytes) | 0.66 GB | 6.6 GB |
| `core.alert_step` (20,000,000 x 182 bytes) | 3.64 GB | 36.4 GB |
| Total | about 4.3 GB | about 43 GB |

`landing.source_record` and `core.measure_daily` were not sized. The first depends on payload size and how
often records change; the second on identities, measures, offerings and days. `core.cutover_identity_window` was
not sized either: it holds one row per covered identity and system pair, so it follows the cut-over rows (it was
tested with 4,000 per-family rows). The step count per alert is still a guess. `summary.rebuild_queue` grows by about one row per identity per load statement and holds processed rows for 30 days before the daily purge removes them; it was not sized either.

## 12. Migration plan

The schema file is the target state. The database migrations are in `migrations/` in this repository: `b0001` creates the whole
schema (design revision 10) in one ordered SQL file and `b0002` applies the review fixes of section 13.4. The nine migrations
that came before them (the reviewed revision-7 baseline, the ingest service's own, the revision-10 upgrade and the extensions) were
squashed into `0001` on 2026-12-18, because no hub had been deployed: there is no upgrade path from them and none is needed.
The migrations converge to the file, except for the deliberate differences listed under "Migrations" in section 5.1 (the
catalog test proves it). How to deploy them is in the README, "Deploying migrations".

**What revision 10 drops or redefines, for the migration writer** (against revision 9 as pushed at `c314beb`; `CREATE OR REPLACE`
covers the functions listed as redefined, everything else needs an explicit statement; the cut-over request tables are empty
outside a transaction's last moments, so nothing is lost by changing them):

| Kind | Object | Change |
|---|---|---|
| Table | `core.cutover_refresh_request` | Drop the primary key `cutover_refresh_request_pkey (queued_xid)`; add the column `customer_id bigint` (NULL = the full marker) and `UNIQUE NULLS NOT DISTINCT (queued_xid, customer_id)`; drop the constraint trigger `cutover_refresh_at_commit` from it; add the triggers `cutover_refresh_request_no_update` (BEFORE UPDATE, 23001) and `cutover_refresh_request_arm` (AFTER INSERT, statement, `REFERENCING NEW TABLE AS new_rows`, which it needs: without it the function fails with "relation new_rows does not exist") |
| Table | `core.cutover_refresh_xact` | New: `queued_xid xid8 PRIMARY KEY DEFAULT pg_current_xact_id()`, the triggers `cutover_refresh_xact_force_xid`, `cutover_refresh_xact_no_update` and `utc_guard`, and the deferred constraint trigger `cutover_refresh_at_commit` (the name moves from the request table to this one) |
| Trigger | `core.source_cutover.source_cutover_windows` | Dropped, replaced by `source_cutover_windows_ins`, `_upd` and `_del` (statement triggers: `_ins` has `REFERENCING NEW TABLE AS new_rows`, `_upd` has `OLD TABLE AS old_rows NEW TABLE AS new_rows`, `_del` has `OLD TABLE AS old_rows`) |
| Function | `core.cutover_refresh_after_cutover()` | Dropped, replaced by `core.cutover_refresh_after_cutover_ins()`, `_upd()` and `_del()` |
| Function | `core.cutover_refresh_request_add()` (no arguments) | Dropped, replaced by `core.cutover_refresh_request_add(bigint[], boolean)` |
| Trigger | `core.identity_xref.identity_xref_audit` | Redefined from `AFTER INSERT OR UPDATE` to `AFTER INSERT`; new trigger `identity_xref_audit_upd` audits an update when the row is manual before or after it |
| Functions, new | | `core.cutover_family_roots(bigint[])`, `core.cutover_family_customers(bigint[])`, `core.cutover_refresh_apply(bigint[])`, `core.cutover_refresh_run(bigint[], boolean)`, `core.cutover_refresh_request_arm()`, `core.cutover_refresh_request_no_update()`, `core.cutover_edit_lock()`, `core.type_has_equality(oid)`, `core.row_cols_sql(regclass, text[])`, `core.refuse_ticket_id_change()`, `core.refuse_alert_id_change()`, `core.refuse_cutover_id_change()`, `summary.rebuild_queue_refuse_update()` |
| Functions, redefined | | `core.customer_hierarchy_guard()`, `core.merge_guard()`, `core.merge_customer(bigint, bigint, text)`, `core.identity_allocation_share_check()`, `core.deal_quantity(...)`, `core.queue_rebuild()`, `core.queue_ticket_rebuild()`, `core.queue_alert_rebuild()`, `core.queue_ticket_sla_rebuild()`, `core.row_compare_sql(regclass, text[], boolean)`, `core.refresh_cutover_windows()`, `core.cutover_refresh_after_link_insert()`, `core.cutover_refresh_after_link_update()`, `core.cutover_refresh_after_customer_update()`, `core.cutover_refresh_at_commit()` |
| Views, redefined | | `core.v_cutover_window_expected` (winning row per family top, entity and pair first), `landing.v_feed_health` (a backfill is not a counted failure) |
| Triggers, new | | `ticket_id_immutable` on `core.ticket`, `alert_id_immutable` on `core.alert` and on every partition (row triggers are cloned to a partition made later), `source_cutover_id_immutable` on `core.source_cutover` (BEFORE UPDATE, 23000, M1), `source_cutover_edit_lock` on `core.source_cutover` (BEFORE INSERT OR UPDATE OR DELETE, statement, takes the one `CEM4` lock at READ COMMITTED, V round), `rebuild_queue_refuse_update` on `summary.rebuild_queue` |
| Locks | Advisory classes | `CEM1` is 1128615217 (the old 1128746289 spelled 'CGM1'), `CEM2` 1128615218 the cut-over refresh, `CEM4` 1128615220 the one edit lock of `core.source_cutover` (key 0; there is no per-pair key: compared with revision 9 no pair function ever existed); no function takes `CEM3` (1128615219) any more. A deployment that holds the old class in its own code must change it. A deployment break: edits of cut-over rows now take turns (one lock), and an `INSERT`, a `DELETE` or an `UPDATE` that matches a row of `core.source_cutover` in a REPEATABLE READ or SERIALIZABLE transaction now fails with `P0001` (it was accepted before revision 10); run those changes at READ COMMITTED, the default (a refused statement can still wait for a row or a unique key and fail `40001`, `23505` or `40P01` first: item 55). Row-lock grants (rows below): revoke any wider `UPDATE` on `core.customer` from the roles whose only need is writing links or children; merge callers, stewards and customer loaders keep theirs (W2) |
| Row locks | Link guard and hierarchy guard | The customer or parent row is read `FOR KEY SHARE`; the merge mark takes the row `FOR UPDATE` (5.2, items 9, 48). Deployment requirement: writers of links and of customers with a parent need `GRANT UPDATE (created_at) ON core.customer` (not inert, row-lock exposure accepted, L3, V5, W2: revoke any wider `UPDATE` on `core.customer` from the roles whose only need is writing links or children; merge callers, stewards and customer loaders keep theirs); loaders migrated from revision 9 with only `INSERT` and `SELECT` fail with "permission denied for table customer" until it is made |

A new database starts from the file or from the migrations. The schema creates yearly partitions from 2025 (the
backfill reaches back 18 months before go-live) through the current UTC year plus 2, so the backfill has
somewhere to land. A daily job keeps adding years.

## 13. Verification

### 13.1 Cold adversarial review: three rounds and four pre-push reviews

Each round used two reviewers given the files and the owner's requirements but none of the design
reasoning: one for the data model, one for scale, operability and access. Round 1 also had a builder
read-through. The pre-push review of revision 7 had one reviewer for each of five axes (security, performance,
consistency, bugs, edge cases), again without the design reasoning. The second pre-push review, of revision 8, used
the same five axes. The third, of revision 9, used five axes too (security, performance, regression, bugs, edge cases) and the
same rule: no design reasoning, only the files and the requirements. Revision 9 reached GitHub at commit `c314beb`
(on `main`), pushed by the owner by hand on 2026-11-29, before this third review's fixes existed. The fourth review,
of the first version of revision 10 (the commit that applied the third review's findings), used the same five axes and
the same rule. Revision 10 now also applies the fourth review's findings (the fix round below) and will be re-reviewed
before it is pushed.

| Round | Data model | Scale and access |
|---|---|---|
| 1 (revision 1) | Blocker, 23 findings | Blocker, 16 findings |
| 2 (revision 2) | Blocker, 20 findings | Fix first, 17 findings; no architecture change needed |
| 3 (revision 4) | Blocker, 5 critical, 16 important, 4 minor. Three of the four minor findings were fixed in revision 6; the fourth (alerts following a migrated ticket) in revision 7 | Fix first, 3 critical, 7 important, 5 minor; no architecture change |
| Pre-push (revision 7) | Consistency: concerns. Bugs: concerns. Edge cases: concerns | Security: concerns. Performance: blocker, with 1 critical |
| Second pre-push (revision 8) | Consistency: concerns. Bugs: concerns. Edge cases: concerns | Security: concerns. Performance: concerns |
| Third pre-push (revision 9) | Regression: 1 minor. Bugs: 2 important, 1 minor. Edge cases: 1 important, 1 minor | Security: 2 minor. Performance: 1 important |
| Fourth pre-push (revision 10, first version) | Regression: 1 minor. Bugs: 2 important, 1 minor. Edge cases: 1 minor | Security: 2 minor. Performance: 1 critical, 3 important |

The pre-push review gave 40 findings in all: 1 critical, 18 important and 21 minor. Revision 8 applies them.
The second pre-push review gave 24 findings in all: 0 critical, 13 important and 11 minor. Revision 9 applies them.
The third pre-push review gave 9 findings in all: 0 critical, 4 important (F1 to F4) and 5 minor (F5 to F9).
Revision 10 applies them.
The fourth pre-push review gave 11 findings in all (G1 to G11): 1 critical, 5 important and 5 minor. It also found three of the
third review's fixes only partly done: F1 (the scoped path it added was quadratic), F3 (concurrent deletes of a pair's rows
missed the rebuild) and F7 (the merge proposals and the equality test). They resolve with G1, G3 and G4, G6, and G7 and G8.
This revision 10 applies them.

**Round 2 findings and what revision 3 did**

| Finding | Resolution in revision 3 |
|---|---|
| Bundles nested more than one level were double-counted | The parent-line rule is gone. Quantity is resolved per deal and offering by grouping, which has no levels |
| One child line zeroed a bundle for its whole term, ignoring dates, status and sign | Quantity is worked out for a given day from the lines in force that day. Amendments and add-ons are separate deals that add or net off |
| Merging hid a duplicate's ended links from the offboarding check | The last-customer view resolves through merges. Tested with an ended link on a merged customer |
| Link changes, hierarchy moves and mapping changes did not all queue a rebuild | One queue trigger covers links (both directions), hierarchy moves, ticket supersession, audit-mode changes, SKU mappings and deal decisions. Links can no longer be repointed in place |
| Two-hop ticket migrations lost the original open time | The chain is walked to its start; earliest open time and total effort are kept |
| Deleted tickets still counted as open; a new open status was ignored; children of a migrated parent were orphaned | Deleted rows excluded; "open" read from the lookup table; children follow the parent's successor |
| The review list never drained and the override was too coarse | The override is per deal and offering, and recording which side is right clears the entry (revision 4 dropped the "confirm the default" mode: a mismatch is an error, not a default) |
| A migrated ticket could be counted on two past days | Supersession queues a rebuild from the legacy open day |
| Looking up an ID whose link had ended returned no customer | Lookup falls back to the last customer and flags the link as not current |
| Merge failed when the survivor sat under the duplicate; direct merges were possible | Handled in the procedure; direct merges refused; a merged customer cannot be a parent |
| Loop guard missing on two self-references | Added to source-system successors and measure supersession |
| Mapping status could contradict the mapping rows | The status column is gone; "unmapped" is derived from the rows |
| Double submit of a cost was accepted when the form sent no ID | The ID is required and has no default |
| The sold-quantity view became quadratic at 500,000 lines on default memory | Rewritten as grouped aggregation. 0.6 s at 500,000 lines with 4 MB work memory |
| Partition helper failed silently and stalled ingest for 4 s | Raises on any failure; lock timeout set to 5 s; a horizon view to alert on |
| Retention could drop months whose rollups were never built | Nothing is dropped any more; the drop helper was removed |
| An unchanged re-pull still moved `updated_at` on identities | "Seen again" no longer counts as a change. Loader rule added for the write itself; alert partitions leave 15% free space |
| The loop check ran on every upsert that named the column | It now runs only when the reference changes |
| The offboarding look-alike view took 10.7 s | Driven from the few offboarded customers into the name index |
| Ending links moved past activity to "unmatched"; missing days read as zero | Summaries resolve through the last customer; a missing-day view added |
| "Open" hard-coded in an index and a view | Index covers all statuses; the view reads the lookup |
| Definer-rights functions could be abused; role gaps | No function runs with elevated rights and the schema defines no roles: access control is infrastructure's |
| Date handling used the session's zone and treated end dates as exclusive | "Today" is the UTC day (a zone setting in revision 3, removed in revision 4); end dates are inclusive |
| A deleted identity still counted as live | Excluded |
| Volume of `alert_daily`, landing versions and daily measures understated | Recorded as an assumption in section 6 (the owner has since given real figures). Not changed: with everything retained these need real numbers before choosing a remedy |

**Round 3 findings and what revision 6 did**

| Finding | Resolution in revision 6 |
|---|---|
| C1. A migration chain was counted twice when a middle hop was deleted or in audit mode | A ticket counts only if no later hop of its chain is live, through deleted and audit-mode hops, up to 20 hops |
| C2. Contract status ignored lines with no end date | A line with no end date runs until further notice: the last end date is `infinity` and the family is in term |
| C3. Two bundle SKUs mapping one offering were added silently | Still added as the provisional count, but listed as `several_bundles_cover_offering`. New override mode `fixed` with a `fixed_quantity` lets a steward state the number |
| C4. The rebuild queue missed changes that rewrite past rollups | Sold lines, deals, SKUs, unit conversions, measure definitions, more ticket columns and customer merges now queue a rebuild, only when a column that matters changes |
| C5. A won line with no start date and no deal close date vanished | The start date falls back to the day the line was created, the same date the mapping uses, and the deal is listed as `no_start_date` |
| I1. An unmapped bundle and an unmapped plain SKU in one deal lost quantity | For unmapped quantity all lines are added, bundle or not |
| I2. Units that disagree inside a deal were double counted | Lines are converted to the offering's default unit first. Where no conversion exists the units stay apart and the deal is listed as `unit_disagreement` |
| I3. The bundle and lines check used whole-deal totals | It is made on each start date of the deal, using the lines in force that day |
| I4. SKU replacement followed one hop and ignored dates | The replacement chain is followed up to 10 steps to the first SKU with a mapping in force on the line's date. The unmapped list also shows SKUs sold today whose mapping has lapsed. New view `core.v_sku_chain` |
| I5. Fee and other non-product lines extended the contract term | The term comes only from mapped, non-ignored lines of won deals with positive quantity |
| I6. A stale open renewal outranked the latest lost one; an unknown stage counted as open | Only the latest renewal decides. An unknown stage gives the new status `needs_stage_mapping` |
| I7. A child's effective parent followed one hop | It resolves to the live row of the parent's whole chain |
| I8. The rebuild start day used only the immediate legacy ticket | It uses the earliest open time over the whole chain |
| I9. Merging a grandparent into its grandchild failed | The survivor is lifted when it is any descendant of the duplicate |
| I10. A merge left a permanent steward override | New column `parent_override_origin`. A merge override is dropped when Salesforce next changes the parent; a steward override stays |
| I11. Link history could be erased | Delete is refused, the start cannot move, and an end that is set cannot move |
| I12. Gaps in the UTC guard | The guard covers insert, update and delete, every partition (also those made later) and the check view. GMT-style names are accepted only when the offset is zero now, so Europe/London is refused. An ISO date style is required |
| I13. Costs could be hidden or wiped | A cost is marked superseded only by inserting its superseding row. TRUNCATE is refused on the cost table and both audit logs |
| I14. Discovery proposed a new customer for an offboarded customer's identities | Group membership uses each identity's last customer |
| I15. Case-insensitive matching conflated 15-character Salesforce IDs | New flag `key_is_salesforce_id` on shared-key rules, and the lookup, compare the 18-character form case-sensitively for Salesforce IDs |
| I16. Past quantities follow an identity's latest customer | Not changed on purpose: a corrected wrong match must move history. Recorded as open question 4 |
| M1. The review list included deals that were not won | Won deals only |
| M2. Service-target results of superseded tickets were counted | New view `core.v_ticket_sla_effective` |
| M3. A shared tenant of parent and child was a plain conflict | Labelled `conflict_same_family`, suggesting the family's top customer |

**Round 3 scale findings and what revision 7 did**

The scale reviewer found 3 critical, 7 important and 5 minor issues and said no architecture change was needed.
The owner's volume (about 2 million alerts a year, where the review had assumed millions a day) settled several
of them. The rows below follow the decided changes, in the order they were made.

| Finding | Resolution in revision 7 |
|---|---|
| Critical. Monthly partitions at millions of alerts a day exhausted the lock table | At 2 million alerts a year the partitions are yearly, about 20 in all for the five tables. A statement touches few partitions and holds few locks |
| Critical. The partition helper did too much work and its lock timeout leaked into the caller's transaction | New `core.ensure_year_partitions(table, from year, years)`. It still tries each year on its own and raises at the end. The lock timeout is a function-level setting. The fillfactor parameter is gone, and the helper attaches the UTC guard to each partition it creates |
| Critical. A day's rollup would scan a whole year of a partition | BRIN indexes on the time column of `alert`, `alert_step`, `journey_event` and `landing.source_record` |
| Important. Identity discovery was quadratic: one account that thousands of tenants point at made a giant group | Discovery passes the smallest id along edges instead of listing every pair. Identities with more than 25 edges are skipped and listed in `core.v_identity_hub`. With 3,000 tenants pointing at one account, the hub list took 0.3 s, whole discovery over 50,000 identities 0.5 s, and the largest group had 3 identities |
| Important. A ticket's migration chain was recomputed by recursion on every read | The chain root and depth are stored on the ticket by trigger, and `core.v_ticket_effective` has no recursion. One customer's tickets with `LIMIT 50` take about 2 ms. The full view took 2.0 to 2.1 s, a little over the 2 s target (13.1) |
| Important. Insert-time loop triggers could never catch anything | Removed from every table. Keys are generated, so no existing row can point at a row being inserted. The update triggers stay, and every self-referencing key now has a CHECK against pointing at itself (two were missing, on `customer`) |
| Important. The rebuild queue grew one row per migrated ticket and had no way to drain | `processed_at` and its partial index already existed. The ticket trigger now skips a change when an unprocessed row already covers its day (100,000 migrated tickets queued 45 rows). New view `summary.v_rebuild_pending`. The job claims rows before it rebuilds |
| Important. Partitioned parents had no statistics | New `core.analyze_partitioned_parents()`, scheduled nightly |
| Important. Connection settings and jobs were not written down | Section 11.1: UTC on the connection or role, `plan_cache_mode = force_custom_plan`, a time range on every query on a partitioned table, and the job list |
| Important. The size projection and timing claims did not match measurements | Sizing redone from measured bytes per row (11.3). The earlier "effective tickets 1.0 s" was a `count(*)` that skipped the chain join; the measured full view is 2.0 to 2.1 s |
| Minor. Alert partitions left 15% free for updates that are never HOT | Removed (11.2) |
| Minor. The `alert_step` foreign key costs 6 times the load time | Kept: immaterial at 20 million steps a year, and the integrity is worth it (11.2) |
| Minor. Ticket updates are not HOT because `updated_at` is indexed | Kept: acceptable at this volume (11.2) |
| Minor. `core.lookup_by_any_id` grows with the number of links | Kept: 28 ms at 30,000 links in the review, 21 to 22 ms at 44,000 links here (11.2) |
| Minor. The alert volume assumption was far above the real one | Replaced with the owner's figure everywhere, including the sizing text |

**Pre-push review of revision 7 and what revision 8 did**

| Finding | What was wrong | What revision 8 did |
|---|---|---|
| P1 | The cut-over dates were worked out again for every alert and every child ticket, so one customer's queries took many seconds once cut-over rows existed | The dates are stored in `core.cutover_identity_window` and kept current by triggers. Alert and child-ticket lookups of a chain's live ticket probe an index per row |
| P2 | Every reference to the cut-over dates cost 150 to 220 ms and grew with all cut-over rows, so one customer's 50 newest tickets took over half a second | The views read the stored table with a plain join. The same query takes 3 to 11 ms with 4,000 per-family rows |
| P3 | A status change on a long-lived ticket queued a rebuild from the start of its history, so the hourly job rewrote every past day | A status change queues from the current day or the resolved and closed days. Only changes that reach back keep the chain start |
| P4 | Alert changes queued nothing and `core.alert` has no index on its update time, so the alert rollup had no cheap way to find changed days | Alert inserts and updates queue an `alert_day` rebuild, so the job needs neither a trailing window nor the index |
| P5 | A ticket's chain update fired again on each later hop, which is about n squared updates for a chain of n | The chain trigger no longer re-walks its own updates and uses no setting |
| P6 | The design said the partition helper's lock timeout was 1 s and the code set 5 s | The text now says 5 s |
| S1 | No function pinned its search path, so a function planted in a schema on a caller's path could replace a built-in and bypass a guard or forge an audit row | Every plpgsql and trigger function sets `search_path = pg_catalog, pg_temp` and qualifies its names. Write roles must not have CREATE on any schema (section 11) |
| S2 | The cost-entry, merge and hierarchy guards were switched on by session settings that any session can set | No guard uses a setting. A cost entry is marked superseded by a trigger on the insert of its replacement. A customer can be marked merged only when no open link and no child customer points at it, and `merge_customer` moves everything first |
| S3 | A confirmed link could be stepped back to proposed, re-dated and confirmed again, or rejected so that it vanished from the history views | A link's status moves only from proposed to confirmed or rejected. Confirmed stays confirmed and rejected is final |
| S4 | `core.identity_link` and `landing.source_record` could be truncated | Both refuse TRUNCATE, and so does every `source_record` partition |
| S5 | URLs from source systems were stored with no check, so a script address could reach a dashboard | Every URL column accepts only NULL or an `http://` or `https://` address. Loaders store NULL for other schemes, and the app URL-encodes `source_key` |
| S6 | Several curated and money tables had no audit trail. **Partly addressed** | Audit triggers now cover `shared_key_rule`, `unit_conversion`, `sla_policy`, `fin.fx_rate` and `fin.sold_line_price`. On `sku` and `assignee` only the steward-owned columns and deletes are audited, so a loader's refresh of other columns is not |
| R1 | A test named next year's partition and would fail from 2027-01-01 with no code change | The year comes from `core.utc_today()`, and no script depends on the calendar year |
| R2 | The cost-entry immutability test updated a row that did not exist, so it could not fail | It targets the live row and asserts the refusal |
| R3 | `smoke4.sql` worked only after `smoke3.sql` had run, expected an old rule, and two of its updates named a column that does not exist | It builds its own rows, expects the current rule and uses the right column |
| R4 | Tests that expected an error asserted nothing, so a guard that stopped raising went unnoticed | Every expected refusal runs through a helper and is asserted as an `ok_*` result (70 sites). Removing three guards in turn made the suite fail each time |
| R5 | The design said the rebuild queue queues the same identity or scope once per transaction, but two branches did not, and a note-only change to a link queued work | Every scope is queued once per transaction, a note-only link change queues nothing, and the text matches |
| R6 | The test scripts had stale headers and printed expectations, an unterminated quoted string and checks that did not test what they claimed | The scripts were brought up to date |
| R7 | The design and the viewer page held text that no longer matched the schema (counts, a mode name, partition wording, pointers to open questions, an example code) | The text was corrected, and 13.2 is now labelled as a record of the revision 3 checks |
| E1 | Merging a duplicate into its own top-level ancestor always failed | The lift is skipped when the duplicate sits under the survivor, so a child or grandchild merges into its ancestor |
| E2 | The rollup job could mark a queue row processed before it had read it, so some days were never rebuilt yet showed complete | The job calls `summary.claim_rebuild()`, which marks and returns the rows in one statement, in the same transaction as the rebuild |
| E3 | A writer skipped queuing when another transaction's unprocessed row covered its day. If the job claimed that row before the writer committed, the change was never rebuilt | A trigger skips a row only for its own transaction's rows and never reads another transaction's |
| E4 | A hierarchy move, a merge or a link change after a cut-over changes which tickets and alerts count, but queued no ticket or alert rebuild | A change that alters coverage queues `ticket_day` and `alert_day` rebuilds from the earliest completed day |
| E5 | Two concurrent commits could each add a share for one identity, both pass the check and together exceed 1 | The commit-time check takes an advisory lock per identity. Shares within 0.00001 of 1 count as 1 |
| E6 | One succeeded run with no finish time hid every later success from feed health | A run has status `running` exactly while its finish time is NULL, and the latest success is picked by finish time with NULLs last |
| E7 | Salesforce IDs were compared with case in 18-character form, which ignores case by construction, and a key stored as 15 characters was found only in some paths | Both paths compare `lower(sf_id18(id))` on both sides, with a new index. Two 15-character IDs that differ only by case stay apart |
| E8 | A retried loader batch could stack up duplicate proposed links, and could record a rejected row twice. **Addressed** | A unique index allows one open proposal per identity and customer. The rejected-row duplicate is addressed as well (owner's answer to open question 5, 2026-12-01): one open rejected row per source key and reason |
| E9 | The allocated daily views kept a merged-away customer's ID on the allocated part but resolved merges on the remainder | Both parts resolve through merges |
| E10 | Three equal thirds were listed as shares that do not add to 1 and left a tiny remainder row | A total within 0.00001 of 1 counts as 1 |
| E11 | A summary that had never been built reported no missing days | It is listed once, with no day and `never_built` true |
| E12 | The UTC guard accepted two date styles, so 03/04/2026 landed on different days in different sessions | The guard requires the date style ISO, MDY exactly |
| E13 | Merging a customer with a link that had not started yet failed with a raw check error | Such a link is ended one microsecond after its start |
| E14 | A line with no start date and an end date before the deal's close date was never in force but still set the contract term, and was not listed | `core.v_deal_review` lists it as `ends_before_start`, `core.v_deal_offering` has a column for it, and the term leaves it out |
| E15 | A partitioned table with no partitions had no row in the horizon view, so its alarm could never fire | The view starts from the partitioned tables, so such a table shows 0 and is below the minimum |
| B3 | Late or backfilled tickets and alerts, and changes to severity, class, offering and time worked, queued no rebuild | They now queue, and alert inserts and updates queue through statement triggers on the table and each partition |
| B5 | A won add-on attached to a deal deleted in the source vanished from contract status | A deal is attached only to a live, won parent. Any other deal is a contract of its own and is listed in `core.v_deal_unattached` |
| B6 | A mismatch between bundle and lines that began when a line ended was counted but never listed | The comparison also runs on the day after each line ends |
| B7 | The rule that a 1 means "not stated" ran after ratio and unit conversion, so a bundle typed as 1 on a ratio-2 mapping was flagged | The rule uses the quantity as typed. `core.deal_quantity` takes two more optional parameters for it |
| B8 | One failing year in the partition helper rolled back every year made in the same call | The helper warns, keeps the years it made and returns the count |
| B10 | A merge queued the same identity twice with different customers, so the monitor showed two targets for one identity | One row is queued per identity per transaction |

**Second pre-push review and what revision 9 did**

| Finding | What was wrong | What revision 9 did |
|---|---|---|
| S1b | Several SQL functions that the planner inlines, the deal quantity among them, compared numbers with untyped literals, so an operator planted in a schema on the caller's path could change a deal quantity. | Every inlined SQL function now uses typed literals or a schema-qualified operator. A test plants 176 cross-type operators and checks that none is picked up. `core.sf_id18` stays unpinned because it is an index expression, and its body needs no cast. |
| S6b | A SKU inserted already marked ignored or replaced, and an assignee inserted with a team, wrote no audit row. | Both are audited on insert when a steward-owned column is set. |
| S7 | A merge mark and a new confirmed link to the same customer could pass each other and leave a merged customer with a current link. | The link guard reads the customer with a share lock, so the two wait for each other. (The third review found that lock stalled ordinary updates and deadlocked loaders; revision 10 replaced it with an advisory customer lock, F2 below.) |
| S8 | Any writer can rewrite `core.cutover_identity_window` directly and nothing records it, so a forged row silently drops or keeps records. | Documented, no trigger. A trigger cannot tell the refresh from a direct write without a session setting, and no guard may rely on one. The table is listed as writable by every writer, and the drift view must be monitored (section 11). |
| S9 | A writer could set the transaction key of a rebuild queue row to a future transaction and make that transaction skip queuing. | A trigger forces the key to the writer's own transaction and clears `processed_at`. |
| S10 | Advisory locks were single-key and had no timeout, so any role that can connect could hold one and stall link, merge, cut-over and allocation writes. | The locks are two-key locks with a CEM class number, and the share check and the refresh give up after 5 seconds. Section 11 records that another role can still take a lock of its own. (Revision 10 keeps the 5 seconds for the share check and the nightly refresh only: the commit-time refresh has none, 5.2 items 45 and 47.) |
| N1 | A change to severity, class, offering or time worked on a migrated ticket queued from the ticket's own day, but such a ticket counts at the start of its chain, so the earlier days were never rebuilt. | A ticket's start day is the earliest of its own days and its chain start, and the identity of every hop is queued. |
| N2 | Acknowledged time and first-response time feed the daily totals but did not queue, and service-target results had no rebuild trigger at all. | Both columns count as changes, and inserting, changing or deleting a service-target result queues the ticket from its first day. |
| N3 | While the first cut-over row was uncommitted, a concurrent link or hierarchy change saw no cut-over rows and skipped the refresh, so the windows stayed wrong until the nightly run. | The refresh runs once at commit under a lock and looks for cut-over rows only after taking it, so both orders end with correct windows. |
| N4 | `merge_customer` failed with a raw error when the survivor already held an open proposal for the same identity. | The duplicate's proposal is ended and not repeated. |
| N5 | Insert triggers skipped rows dated today and looked only at the open day, so a load that straddled UTC midnight, or a ticket opened today and closed on a past day, queued nothing. | The day filter is gone and an insert starts from the earliest of the open, resolved and closed days. |
| N6 | Deleting a ticket or an alert queued nothing. | Delete triggers on tickets, alerts (the table and every partition) and service-target results queue the rebuild. |
| N7 | When only the date of a cut-over row for everyone moved, the rebuild started at the old or new date, but a migrated ticket switches its counted row on the start of its chain, which is earlier. | A row for everyone queues every identity from the earliest complete day, whatever changed in it. |
| P7 | Any change to one identity's window queued a rebuild of every identity from the first day, so routine link loads would have rewritten every retained day. | The refresh queues only the identities whose window changed, only for the entity that changed, and nothing when no day is complete. |
| P8 | One global lock held until commit made a second session's confirmed link wait for another open transaction, and each refresh recomputed everything: a merge ran it three times. | The refresh moves to commit and the lock is held only for the commit. A transaction refreshes once. A second session's link no longer waits (3.0 s before, under 1 ms now), and `merge_customer` takes 231 ms at 4,000 rows (751 ms before). A commit that changes coverage still recomputes every window. (Revision 10 recomputes only the touched families, F1 below.) |
| P9 | Windows existed for every identity on every pair, including systems that can never hold that entity, which inflated the refresh and the drift view. **Tried and reverted.** | A filter to the pair's own systems was tried and reverted: a ticket that carries the customer's Salesforce identity then ignored the customer's phased cut-over. Windows stay for every identity of a covered customer. It is recorded as a call made on the owner's behalf (5.2, item 41). |
| P10 | Processed rebuild queue rows were never deleted. The finding also noted a slow one-day read of the ticket view and a slower deal view on adversarial data. | New `summary.purge_rebuild_queue()`, run daily, with an index on processed rows. The one-day ticket read and the deal view are unchanged. |
| R8 | The test runner matched only `ERROR:` lines and ignored psql's own messages and exit status, so a script that died half way could still pass. | The runner fails on a non-zero exit, on any error, fatal or psql message, and on a missing final `END_OF_SCRIPT` line. |
| R9 | A result header with no row, or a row with the wrong field count, was skipped silently, so an assertion over an emptied view passed. | A header with no row fails, a false or NULL cell fails, and the field separator is 0x1f so a pipe in the data cannot shift columns. |
| R10 | Four true-or-false checks were named so that the runner never read them. | They are renamed so that the runner checks them. |
| R11 | One check could never fail, and another proved nothing because the error helper always rolls back. | The first compares the exact refusal. Checks that follow the helper became plain listings. |
| R12 | The viewer page said Salesforce IDs match case-sensitively and described the deal quantity rule in its old wording. | Both purposes were corrected. |
| R13 | Text and test slips: a test script missing from the design's list and six from the README; checks that accepted any error or passed on NULL; the runner did not pin the date style; the partition count and the count of notes were wrong in the design. | Each was corrected. The runner pins UTC and ISO, MDY, and the design states the partition count and the notes correctly. |
| E16 | `TRUNCATE` on the cut-over table left stale windows; the share check could pass under repeatable read; the allocation issue view flagged a merged-away customer; a load run could finish before it started; and a total of 0.99999 was listed although the design counts it as 1. | TRUNCATE is refused; the share check refuses any level but READ COMMITTED; the view resolves merged customers; a check requires `finished_at` not before `started_at`; and the views use one rule: within 0.00001 of 1, the bound included, counts as 1. |

**Third pre-push review and what revision 10 did**

| Finding | What was wrong | What revision 10 did |
|---|---|---|
| F1 (important, performance) | Every commit that confirmed or ended a link, changed a customer's parent or merge target, or touched a cut-over row recomputed every cut-over window under one global lock, even when coverage could not change. One confirmed link took 403 to 420 ms at 4,000 cut-over rows and 670 to 681 ms at 8,000; 50 links in separate transactions took 19.2 s and 33.6 s; with 12 concurrent committers at 8,000 rows 4 failed at `COMMIT` with a lock timeout and rolled back. `SET CONSTRAINTS ALL IMMEDIATE` held the lock to the end of the transaction. The design's 0.2 to 0.4 s was wrong. | `core.cutover_refresh_request` records the touched customers and the commit-time refresh recomputes only their account families, with locks per family (class `CEM2`) taken first, no lock timeout on the commit path, and a full recompute for a change for everyone, a change of the set of pairs, or more than 100 families (5.2, items 37, 46, 47). A link insert and commit on a warm connection went from 108 to 2.1 ms (covered) and 109 to 1.0 ms (uncovered) at 4,000 rows; on a fresh connection 126 to 147 ms became 7.8 to 11.9 ms. 12 concurrent committers on 12 families and on one family all succeed. The reviewers' 12-way failure on revision 9 was not reproduced by this lighter harness. Batch link changes and never use `IMMEDIATE`. |
| F2 (important, bug) | The link guard read the customer `FOR SHARE` until commit, so a Salesforce rename waited for a link transaction (2.99 s) and two loaders deadlocked. The merge mark still used a plain `EXISTS` for children, so a mark under REPEATABLE READ or a re-parent through the foreign key could leave a merged customer with a current link or child. | An advisory customer lock replaces the row lock: `CEM3`, shared by a link and by a child naming the customer as parent, exclusive in the merge mark before its checks. The mark is refused outside READ COMMITTED (5.2, items 9, 48). |
| F3 (important, bug) | A per-customer cut-over row queued nothing, but it changes what every uncovered identity and every record with no identity is measured against when it adds the first row of a pair, removes the last or moves a row to another pair; those records flipped from counted to not counted without a rebuild. | Such a change queues `ticket_all_day` or `alert_all_day` from the first complete day. Other per-customer changes queue the identities whose windows changed (5.2, items 28, 34). |
| F4 (important, edge cases) | Updating a service-target result to another ticket or policy queued nothing, and neither did `UPDATE core.ticket SET ticket_id = DEFAULT` or the same on an alert. | An update of a result queues every ticket named by a row with no identical counterpart; `ticket_id` and `alert_id` cannot change (5.2, items 28, 50). |
| F5 (minor, security) | The forced key of `summary.rebuild_queue` and `core.cutover_refresh_request` was set on insert only, so a writer could update `queued_xid` to a future transaction (or use `ON CONFLICT DO UPDATE`) and make it skip its queuing or its commit-time refresh. | A queue row can change only by being marked processed; a refresh request is never updated (5.2, item 50; section 11). |
| F6 (minor, security) | Demoting a manual `identity_xref` row to a field reference was not audited, and its later delete was not either. | An update is audited when the row is manual before or after it (5.2, item 40). |
| F7 (minor, bug) | The refresh queued only identities whose window changed, though a chain's counted row can move to a hop on an identity whose window did not; deleting a whole chain in one statement computed the chain start after the rows were gone; `merge_customer` moved a proposal that could never be confirmed; `row_compare_sql` failed on a column type with no equality operator, so every update of `core.ticket` then errored; `*_all_day` and per-identity rows for one change were not said to overlap. | Every identity of a chain with a ticket on a changed identity is queued; a chain delete works from the deleted rows plus the remaining ones; the merge moves no proposal when the survivor holds a confirmed open link; such types are compared as text (with the caveat for `set_updated_at`); an `*_all_day` row supersedes (5.2, items 9, 28, 42, 49). |
| F8 (minor, edge cases) | The share check refused above 1 although the design said 0.00001 applied in the check; a successful backfill did not reset the failure count that a failed backfill raised; the lock class 1128746289 was labelled `CEM1` but spells `CGM1`; one-row statements paid 0.2 to 1.3 ms in the rebuild triggers. | The check refuses above 1.00001; a backfill is neither the last success nor a counted failure; the classes are `CEM1` 1128615217, `CEM2` 1128615218 and `CEM3` 1128615219; statements that touch no row return at once and loaders are told to write multi-row statements (5.2, items 32, 42, 45, 51, 52). |
| F9 (minor, regression) | The test README listed no round 6 script and named only the round 5 scripts that need dblink; the runner ignored the rest of a result set after a cell with a newline; one assertion tested a privilege that a superuser always holds; one echoed an assertion it did not make; one matched refusals on SQLSTATE only; a comment was left from the reverted filter; the viewer rule on rollups omitted the housekeeping exception and the scopes; the design pointed at `migrations/` in terms that read as contradictory; the schema header stated the revision 8 rule for inlined functions. | The README lists all 18 scripts and the 8 that need dblink; the runner keeps the row-count footer on and rebuilds rows from the header's field count, so a newline in a cell can no longer hide rows; the privilege test now writes to the window table as a non-superuser role; the missing assertion is made; refusals are matched on SQLSTATE and message; the stale comment is gone; the viewer rule is complete; sections 5.1 and 12 say the migrations belong to the API project and number the later ones 0007 and up; the header states the revision 9 rule (typed literals or `OPERATOR(pg_catalog.x)`, no implicit cast). |

**Revision 10 fix round (fourth review)**

| Finding | What was wrong | What the fix round did |
|---|---|---|
| G1 (critical, performance) | The commit-time constraint trigger is `FOR EACH ROW` and the request table held one row per touched customer, so a batched link load fired it once per customer, and every firing after the first walked the rows the first had deleted: 318 ms for 1,000 customers, 636 ms for 4,000, 5.78 s for 16,000 (about a minute for 50,000). | The trigger moved to `core.cutover_refresh_xact`, one row per transaction, armed by a statement trigger on the request table (5.2, item 53). COMMIT of 1,000, 4,000 and 16,000 touched customers: 135 ms and 1.41 s (16,000 not loadable) before; 19, 26 and 46 ms now (22.0 s at 16,000 with this item alone undone). Test: the trigger fires once for 4,000 customers. |
| G2 (important, performance and edge cases) | The advisory locks of the first version of revision 10 (one per distinct customer or parent) ran the shared lock table out of slots: 15,000 proposals, or 15,000 children under distinct parents, in one statement failed with "out of shared memory" at `max_locks_per_transaction` 64, and one session holding 11,000 made another session's 4,000 fail. | The link guard and the hierarchy guard read the customer or parent row `FOR KEY SHARE`; the merge mark takes the row `FOR UPDATE` before its tests; `CEM3` is retired (5.2, items 9, 48). A rename still does not wait for a link, two loaders do not deadlock, and the mark serializes with a link and with a re-parent in both orders. Tests: 20,000 proposals and 20,000 children in one statement each at 64, and the F2 properties re-proved. |
| G3 (important, performance) | The scoped refresh cost more than the full recompute from about 30 families on: nested loops planned for 10 rows (`ROWS 10, 20, 50` estimates) walked millions of rows; 196 ms, 1.23 s and 4.87 s for 20, 50 and 100 families against about 290 ms for a full recompute (the reviewer's fixture). The refresh run also resolved the roots three times and the customers and identities three or four times. | The scoped path is one statement with joins the planner can hash, the misleading `ROWS` estimates are gone, and the family customers and identities are resolved once in the refresh and once in the light check (5.2, item 54). On the fix round's fixture: 40, 234 and 872 ms for 20, 50 and 100 families before; 9, 11 and 19 ms after, against a full recompute of 165 ms before and 82 ms after; scoped stays faster than the full recompute up to 800 families (73 ms). The limit is now 100 lock keys, set by the lock table, not by the speed (5.2, item 46). Test: 90 families scoped against the full recompute. |
| G4 (important, performance) | The cover of a family cost its cut-over rows times its identities (every row covered every identity, duplicates dropped afterwards): one family of 100 customers took 0.58 s, 250 took 3.3 s and 500 took 15 to 17 s per commit, in the scoped function and in `core.v_cutover_window_expected`. | The rows are reduced first to the winning row per family top, entity and pair, then joined to the identities, in the function and in the view (5.2, item 54). One family of 100, 250 and 500 customers (10 identities each, 2 cut-over rows each): COMMIT of one link 424, 2,632 and 11,012 ms before, 10.5, 26 and 75 ms now; full recompute 296, 2,480 and 13,894 ms before, 4, 10 and 70 ms now. Test: the new view equals the old one row for row on a random hierarchy with merged customers, moved links and rows for everyone, and a 400-customer family refreshes in under 1.5 s. |
| G5 (important, bug and edge cases) | A scoped refresh locked only the roots resolved from the post-change state, so a committer that could not yet see a re-parent or a merge resolved the customer as its own root, took a different lock and ran in parallel: stored windows wrong (an identity expected a date, stored none) until the nightly refresh. | The lock keys are the roots union the touched customers, in one ascending loop with the re-resolve (5.2, item 46); a transaction that needs more than 100 keys recomputes everything. Tests (three races with a stalled commit): a link in the old family waits for the re-parent, for the merge, and a re-parent of a linked top waits for its link; drift is empty after each. |
| G6 (important, bug and edge cases) | "First row of a pair" and "last row of a pair gone" were plain tests on the statement snapshot, so two transactions deleting the last two rows of a pair each saw the other's row and neither queued a full marker or a rebuild (windows wrong, summaries wrong); an insert beside a delete of the last row could lose the rebuild. | An exclusive per-pair advisory lock (`CEM4`, 1128615220) is taken before each test, and the test runs as a statement of its own after the lock (5.2, item 55); a transaction that is not READ COMMITTED was given a full marker, replaced in H1 by a refusal. Tests: both reviewers' cases (the second writer waits, then records the pair as gone; the insert and the delete each queue the whole entity), two writers on different pairs do not wait for each other. Superseded in the V round by one lock for every cut-over edit (writers of different pairs now wait; owner decision, below). |
| G7 (minor, bug and edge cases) | `merge_customer` moved a duplicate's proposal for an identity whose confirmed link moved in the same statement (an open confirmed and an open proposed link on the survivor), and left a survivor's own open proposal for an identity whose confirmed link it received, which could never be confirmed. | A proposal is not moved when the duplicate's own confirmed link for the identity moves too, and the survivor's open proposal for a received identity is ended (5.2, item 9). Tests in both directions. |
| G8 (minor, edge cases) | `core.type_has_equality` accepted any `=` in any schema: `box`'s compares areas (a real change missed, and `EXCEPT` errors), and a planted `x.= (json, json)` made the generated SQL fail. | The test is a default btree or hash operator class in `pg_catalog`, in the function and in the two callers' fast path; anything else is compared as text (5.2, item 42). Tests: box, json with a planted operator, arrays, a ticket result with both columns. |
| G9 (minor, security) | The claim that a function cannot be hijacked through the search path held only while `pg_catalog` is searched first: a planted `numeric =` made `core.deal_quantity(NULL, 10, 3)` return 3. | `core.deal_quantity` uses `OPERATOR(pg_catalog.x)`, `pg_catalog.abs` and a searched `CASE` and is still inlined; the header, item 39 and section 11 say "when `pg_catalog` is searched first" for the other inlined bodies. Test: five planted operators and functions in a schema placed first change no answer on a 3,000-row grid. |
| G10 (minor, security and documentation) | The scoped refresh repairs a forged window only in the families it touches, so the drift alert is mandatory (the design said "until the next refresh"); writers need only `INSERT` on the rebuild queue; a comment advised calling the full refresh inside a transaction; the design said the queue trigger must be disabled to set an old `processed_at`; the viewer rule on rollups missed the per-customer pair case; the design did not list what revision 10 drops or redefines; an idle session after `SET CONSTRAINTS IMMEDIATE` stalls full-marker commits. | Items 44, 47, section 11 and 11.1, the schema comments, the viewer and the migration list in section 12 say each of these. |
| G11 (minor, regression) | Six refusals in `round7_queue.sql` were matched on SQLSTATE only; the role of `round6_cutover.sql` had a fixed cluster-wide name that collides between parallel runs. | Each refusal is matched on SQLSTATE and message; the role name carries a hash of the database name. |
| H1 (important, edge cases) | The G6 fallback was partial: `core.cutover_pair_lock` returned false outside READ COMMITTED and the callers recorded the full marker, but the full recompute at commit runs on the same old snapshot and cannot see a concurrent writer's committed change. Proof: one session at READ COMMITTED deletes one per-customer row of a pair while a REPEATABLE READ session (snapshot first) deletes the other; both commit, the pair has no rows, and `core.v_cutover_window_drift` shows an identity with an expected NULL and a stored infinity, silent until the nightly refresh. A zero-row `DELETE` under REPEATABLE READ also recorded the full marker. | `core.cutover_pair_lock` returns nothing and raises `P0001` ("core.source_cutover must be changed in a READ COMMITTED transaction (this one is %)") when it has a pair to lock outside READ COMMITTED; the `NOT v_fresh` terms are gone from the statement triggers and `core.queue_rebuild`; a statement that changes no row passes and records nothing. Items 43, 55, section 11 and the viewer state the remaining limit (a link or hierarchy write outside READ COMMITTED may leave drift until the nightly refresh). Partial: an `UPDATE` was still accepted (L1, L2). Tests: the two-session case (the second session is refused at once, the other row stays, no drift), insert and delete refused under REPEATABLE READ and SERIALIZABLE, zero-row statements pass and record nothing, READ COMMITTED unchanged. |
| H2 (minor, performance) | The cut-over branch of `core.queue_rebuild` took the `CEM4` pair lock on an `UPDATE` too, although its test compares `NEW` with `OLD` and (so the row said; V1 showed it also read `summary.day_state`, W-R2) reads no table: date moves for different customers on one pair waited for each other until commit (one hit a 2 s `lock_timeout`; 8 ms without the wait). | The pair lock is taken for an `INSERT` (the pair of the new row) and a `DELETE` (the pair of the old row) only (L1 added both pairs for an `UPDATE` that changes the pair). Test: two sessions move the dates of two customers of one pair, neither waits. Reversed by the owner decision of the V round: one lock for every cut-over edit, so date moves wait (the test now asserts that they wait). |
| H3 (minor, performance) | Every customer `UPDATE` and link write queued a `core.cutover_refresh_xact` row and a deferred trigger even when no request row was written (a rename: one `xact` row, no request row). | `core.cutover_refresh_request_add` returns before any statement when it has nothing to record, and the arm trigger takes `REFERENCING NEW TABLE` and arms only when the statement wrote a row. Tests: a rename and a proposal write no `xact` row; a confirmed link still does. |
| H4 (minor, security) | `FOR KEY SHARE` in the hierarchy and link guards needs `UPDATE` on a column of `core.customer`; a role with `SELECT` on `core` and `INSERT` on `identity_link` got "permission denied for table customer". | Documentation: item 48 and the infrastructure-grants row of section 11 require a column-level `GRANT UPDATE (<column>)`, never table-level (L3 names `created_at` and says no column is inert). |
| H5 (minor, regression and documentation) | The test README named the old advisory customer lock; two comments in `round7_cutover.sql` said "100 families" and "key 0 shared plus family root"; `core.cutover_refresh_xact_no_update` raised a message naming the request table; item 54 and the G3 row, and a schema comment ("ran for minutes"), gave different measurements for the same run; G10 was counted as security but labelled documentation. | README and comments corrected; the message names `TG_TABLE_SCHEMA.TG_TABLE_NAME` (test matched on both tables); one measured set everywhere (40, 234 and 872 ms against 165 ms, item 37); G10 is labelled "security and documentation"; a boundary test for the 100-key threshold. |
| L1 (important, bug) | H2 removed the pair lock from an `UPDATE` of a cut-over row, so a re-point (legacy, successor or entity) no longer waited for a delete of the old pair's other row. Proof (READ COMMITTED): pair P has rows for A and B, pair Q one for C, identity K linked to C; one session deletes A's row, another re-points B's row to Q and returns at once; the re-point commits first, the delete second, and P has no rows while K's window for P stays at infinity (`core.v_cutover_window_drift`), silent until the nightly refresh. Measure and health-finding rows were never locked on an `UPDATE`. | An `UPDATE` that changes (entity, legacy, successor) locks both its old and its new pair through `core.cutover_pair_lock`: in `core.cutover_refresh_after_cutover_upd` over the pair-changed rows (every entity), in `core.queue_rebuild` for tickets and alerts (M5 removed the second: the statement trigger alone locks an `UPDATE`). Date-only and customer-only updates stay lock-free. Tests: the two-session re-point against a delete for a legacy re-point, a successor re-point and an entity change (the re-point waits, no drift), and the lock set of a re-point. Superseded in the V round by one lock (the races stay, the lock-set assertions are now "the one lock and nothing else"). |
| L2 (important, edge cases) | A pair-changing `UPDATE` under REPEATABLE READ or SERIALIZABLE was accepted and recomputed on its stale snapshot (the H1 defect, via `UPDATE`); date-only and customer-only updates were accepted at any level while items 43, 55 and section 11 said a change of a cut-over row is refused. | Owner decision: every change of a cut-over row is refused outside READ COMMITTED. The statement trigger `core.cutover_refresh_after_cutover_upd` refuses the update with `P0001` and takes no lock (the first version refused a pair-changing update through the pair lock and the other updates only when a covered column changed; M3 made it every update that matches a row); a statement that matches no row passes. Items 43, 55, the CEM4 note, section 11, the known-limits row and the viewer say so. Tests: re-point, entity change, date-only and customer-only updates refused under REPEATABLE READ (and a date move under SERIALIZABLE), the two-session race refused at once, a zero-row update passes and records nothing. |
| L3 (minor, security) | The grant text said `GRANT UPDATE (<one inert column>)`, but no column of `core.customer` is inert: every update fires the audit, `updated_at`, rebuild and cut-over triggers (wrong for `created_at`, M6), and the grant also allows `FOR UPDATE` and `FOR NO KEY UPDATE` row locks (and `FOR SHARE`, M6). | Items 48 and the infrastructure-grants row of section 11 name `created_at` (audited by `customer_audit`) and record the row-lock exposure as accepted (M6 called it a new exposure, not like S10; V5 corrected that to "new only for writers of child customers and for `FOR UPDATE`"; the V-round review (W2) showed "and for `FOR UPDATE`" false too: new only for writers of child customers); the Row locks row of the drops and redefines list carries the deployment requirement (revision 9 loaders fail with "permission denied for table customer" until the grant is made). |
| L4 (minor, regression) | The drops and redefines list said `cutover_refresh_request_arm` is "(AFTER INSERT, statement)" without its transition table; this section and the checks below gave stale counts and omitted the H round; `tests/schema/README.md` and the header of `round8_fixes.sql` stopped at G; the H5 boundary test used 61 and 102 keys and never pinned 100 and 101. | The list names `REFERENCING NEW TABLE AS new_rows`; counts below are from the last run; README and the header cover G1 to G9, H1 to H5 and L1 to L4; the boundary is pinned at exactly 100 keys (scoped) and 101 keys (full). |
| M1 (important, security, edge cases, regression and bug) | `UPDATE core.source_cutover SET source_cutover_id = DEFAULT` skipped everything the statement triggers do: all of them join the old and the new transition table on the id, and a row whose id moved matched nothing. The id is `GENERATED ALWAYS`, which still allows `= DEFAULT`, and no immutability trigger existed (`core.ticket` and `core.alert` have one). Proofs (four reviewers): a ticket re-point plus `= DEFAULT` left 8 drift rows and a date-only change 2 at READ COMMITTED; under REPEATABLE READ a measure date move or re-point was accepted with no request row; an id-only change can change which row of a pair wins (the lowest id). | A `BEFORE UPDATE` row trigger `source_cutover_id_immutable` (`WHEN` the id is distinct) calls `core.refuse_cutover_id_change()`, which raises `23000` in the form of `ticket_id_immutable`. Tests: id plus date, id plus re-point (ticket, measure, health finding), id only, an explicit id (`428C9`), at READ COMMITTED and REPEATABLE READ; no row changes (four "nothing recorded" and "no drift" assertions of this row were dropped in the V round: a refused statement is rolled back whatever the trigger does, so they were true without the fix, V3). |
| M2 (important, regression) | The old-pair lock of the statement trigger was unpinned: removing its old-pair branch left `round8_fixes.sql` all green, and removing the whole lock call failed one assertion, because every race test moved a ticket row and `core.queue_rebuild` locked it anyway. | Two-session races, re-point against delete in both orders, for health-finding and measure rows (legacy, successor and entity re-points), and for ticket and alert rows; lock-set assertions for health-finding and measure re-points (V round: now the one lock and nothing else). Mutations: without the old-pair branch 30 `ok_*` cells fail, without the lock call 35 (counted on the M section of the script). |
| M3 (minor, security) | The refusal outside READ COMMITTED compared only legacy, successor, entity, customer and date, so a `note` or `decided_by` change passed under REPEATABLE READ although the owner's decision is that every update of a cut-over row is refused; items 43, the CEM4 note, 55, section 11, the known-limits row and the L2 row said "every" or "unchanged-column updates pass"; the L2 row and item 43 attributed the refusal to `core.cutover_pair_lock`, which for a measure or health-finding row never ran first. | The statement trigger refuses whenever `EXISTS (SELECT 1 FROM new_rows)` outside READ COMMITTED; a statement that matches no row still passes. The sites above, the viewer, the README and the test header say "every update that matches a row" and name the `IF` of `core.cutover_refresh_after_cutover_upd` as the refusal of an `UPDATE`. Tests: a real note change and a `decided_by` change refused (the old test, `note = note`, changed nothing and passed); the row for everyone, a measure, a health finding, a re-point under SERIALIZABLE and a customer-only move refused; a note change at READ COMMITTED passes, records nothing and takes no lock. |
| M4 (minor, performance) | The statement trigger ran five unindexed joins of the two transition tables per `UPDATE` (three before L1), quadratic when a cached plan from small statements is reused. | One pass: `new_rows` joined to `old_rows` once, a lateral flag for changed and for moved, a lateral `VALUES` of the new and the old key and customer, aggregated into the keys, the customers and the full marker; after the refusal, which comes first (an `IF` at the top, before the pass), `core.cutover_refresh_request_add(customers, full)` (the V round removed the keys and joins with a `FULL JOIN`). The requests recorded are the same. Measured on the fix round's fixture (rolled-back `UPDATE` of the date, trigger included, no commit-time refresh), before and after: 2,000 rows 229 and 88 ms in a fresh session, 704 and 238 ms after 20 small updates in the session; 10,000 rows 3.79 s and 0.45 s fresh, 16.4 s and 3.9 s after small updates; one row after the bulk update 0.55 and 0.48 ms (the 5.76 ms single-row case of the fifth review did reproduce: 5.7 to 5.9 ms of trigger time at `ed6a2e0` in two of three runs, V4). |
| M5 (minor, bug) | The `UPDATE` arm of the pair lock in `core.queue_rebuild` added no correctness (its test compares the new row with the old one and reads no table) and made an avoidable deadlock for tickets and alerts: it locked row by row before the statement trigger's key-ordered locks. | The `UPDATE` arms are gone (the claim "reads no table" was wrong: the arm also read `summary.day_state`, V1); `core.queue_rebuild` locks for an `INSERT` and a `DELETE` only, and the statement trigger locks every moved row's old and new pair in key order. Test: two statements that re-point ticket rows of the same two pairs in opposite orders (a test-only trigger sleeps after each row so the first statement holds its first row's locks): a deadlock (`40P01`) before, both succeed after; and the re-point against delete races of M2 still wait. |
| M6 (minor, security and documentation) | Item 48, the infrastructure-grants row of section 6 and the L3 row said every update of `core.customer` fires the audit, `updated_at`, rebuild and cut-over triggers (false for `created_at`); the S10 analogy was called wrong ("a new exposure: `FOR UPDATE` and `FOR SHARE`"; V5: `FOR SHARE` was already possible at revision 9); section 12 did not spell out the transition tables of the three statement triggers nor say that cut-over changes fail outside READ COMMITTED; the revision 10 checks said the H round was not reviewed; one test, `ok_l2_and_the_refusal_took_no_pair_lock`, was vacuous (`pg_temp.err` rolls back its subtransaction and releases the lock). | Each text says what is true; the vacuous test is removed. |
| V1 (important, bug) | The `UPDATE` arm of `core.queue_rebuild` read `summary.day_state` (the first completed day, `CONTINUE WHEN v_day IS NULL`) in a row trigger that ran before the statement trigger's lock was granted, so the value was stale by the whole wait. Proof (two sessions, READ COMMITTED): pair P has rows for A and B; s1 deletes A's row and stays open; s2 re-points B's row and waits. Case A: no complete `ticket_daily` day existed when s2 started and one completed during the wait: the M-round schema queued nothing, `ed6a2e0` queued `ticket_all_day` from that day (P was gone and the default changed, so the day built under the old default was never queued). Case A2: a day earlier than the first one was backfilled during the wait: queued from the later day. The comments and items said the `UPDATE` test "reads no table" (draft, items 55 and the M5 row). | Closed by the one lock (owner decision, below): it is taken before any row trigger, so the day_state read runs after the wait on a fresh snapshot. Every "reads no table" claim is corrected. Tests V1 case A and A2 (the day that completed, the day that was backfilled), V1b (the row version a waiting update or delete sees); case A and A2 are false on the M-round schema (3 cells) and true now. |
| V2 (minor, regression) | The draft and the known-limits row said an `UPDATE` cannot be one of the deadlocking statements; a re-point deadlocks with a multi-row `DELETE` or `INSERT` (40P01, retryable, no worse than `ed6a2e0`: the delete's row triggers lock pair by pair while the re-point's statement trigger locks both in key order). | The pair-lock deadlock no longer exists (one key, nothing to order). Draft comment and the known-limits rows rewrite the limits that remain: an explicit row lock before an edit, `CEM2` before `CEM4`, a transaction left open, a role that holds the lock (S10), a day that completes after the statement queued. Tests: V2 re-point against a multi-row `DELETE` in both orders of the two pairs (one order deadlocks on the M-round schema, both succeed now), and the two remaining deadlocks asserted as detected (`40P01`, exactly one statement rolled back). The list of remaining limits was incomplete; it is now item 55, limits 1 to 10 (W1, X). |
| V3 (minor, regression) | Test gaps: (a) the key order of `core.cutover_pair_lock` was unpinned; (b) the header of `round8_fixes.sql` said M4's recording was checked by the L tests: false (dropping `n.customer_id IS NULL`, `o.customer_id IS NULL` or `m.changed` from the full marker survived `round8` and five other scripts); (c) four M1 assertions (`ok_m1_rc_nothing_recorded`, `ok_m1_rc_no_drift`, `ok_m1_rr_nothing_recorded`, `ok_m1_no_drift_at_the_end`) stayed true without the M1 fix; (d) `ON CONFLICT DO UPDATE`, `MERGE` and id changes at SERIALIZABLE were unpinned. | (a) is moot (one key): instead V3a pins that the lock is held when every row trigger runs, for plain DML, `MERGE`, `ON CONFLICT DO UPDATE` and data-modifying CTEs, and that the trigger is BEFORE STATEMENT; moving it to an AFTER trigger fails 11 cells and removing it 24. (b) The recording of a changed row is asserted: customer to NULL and NULL to customer (customer and full marker), customer to customer (both, no marker), date only, a re-point, a note on the row for everyone (nothing); each of the three mutations fails one cell; the header is corrected. (c) The four assertions were dropped: the statement is rolled back whatever the trigger does, so they said nothing (the row-signature assertions stay). (d) Pinned at SERIALIZABLE and REPEATABLE READ: `ON CONFLICT DO UPDATE` refused, a conflict that inserts nothing passes, `MERGE` update, delete and insert refused, a `MERGE` that matches nothing passes, id changes refused (`23000`); and the refusal for an `INSERT` and a `DELETE` of each of the four entities (removing it from the insert trigger or the delete trigger fails 5 cells each). |
| V4 (minor, performance) | (a) The update statement trigger joined its two transition tables with an inner join that the planner turns into a nested loop from a cached plan: a 10,000-row date move after 20 small updates took 3.9 s, 2,000 rows 0.24 s; (b) the old and the new pair key were computed for every row; (c) `core.queue_rebuild` took the pair lock for an `UPDATE`; (d) the design said the single-row-after-bulk case did not reproduce. | (a) `FULL JOIN` (hash or merge join, never a nested loop) with a comment saying why. (b) and (c) are moot: there are no keys and no pair lock in `core.queue_rebuild`. (d) corrected (M4 row). Measured (a rolled-back `UPDATE` of the date of 1, 2,000 and 10,000 of 10,000 cut-over rows, row triggers included, no commit-time refresh; the range of three runs): in a fresh session, 1 row 2.7 to 3.9 ms before and 2.8 to 3.4 ms now, 2,000 rows 91 to 108 ms before and 64 to 71 ms now, 10,000 rows 479 to 493 ms before and 321 to 334 ms now; after 20 small updates in the session, 1 row 0.4 to 0.5 ms before and 0.3 to 0.7 ms now, 2,000 rows 239 to 243 ms before and 62 to 67 ms now, 10,000 rows 4,041 to 4,163 ms before and 322 to 335 ms now (before is the M-round schema, `01561b3`). Test: the trigger source uses the `FULL JOIN` and the 10,000-row move after 20 small updates takes under 1,500 ms (a nested-loop mutation fails both cells). |
| V5 (minor, security) | The grant text called the row-lock exposure new, but at revision 9 (`c314beb`) `core.merge_guard` read the customer `FOR SHARE` as the invoker, so link writers already needed `UPDATE` on some column; `idle_in_transaction_session_timeout` was offered as the safeguard though a role can change it for its own session. | Items 48 and the section 6 grant row say the exposure is new only for writers of child customers (the hierarchy guard) and for `FOR UPDATE` (W2: "and for `FOR UPDATE`" was false and is gone), and that the timeout protects against accidents only; acceptance rests on granting trusted roles. The Row locks row of section 12 adds "revoke any wider `UPDATE` on `core.customer`", and since W2 the Locks row does too, both naming the roles it applies to. |
| V6 (minor, security and documentation) | The draft comment on the id trigger said a row trigger "with no dependence on a setting applies to every session" (false under `session_replication_role = replica`); "Revision 10 checks" said the L round was not re-reviewed and pointed at the L findings the wrong way; the M6 row cited items 43 and 55 for text in item 48, section 6 and the L3 row; the M4 row said the refusal comes after the one pass (the code refuses first); item 43 had an unclear history sentence; the count of false cells before the M round was 24 (measured 23 twice). | Each text says what is true: the comment names the setting, "Revision 10 checks" says which round was re-reviewed by which findings, the M6 and M4 rows are corrected, the history sentence is gone, the count is 23. |
| Owner decision (2026-11-30): one lock | Per-pair locks needed an order that no row trigger could keep, so the G6 to M5 rounds produced a deadlock (V2) and a stale read (V1) each time they were adjusted. | One transaction-scoped advisory lock (`CEM4`, key 0) for every statement that changes `core.source_cutover`, taken by the BEFORE STATEMENT trigger `core.source_cutover_edit_lock` before anything is read. `core.cutover_pair_key` and `core.cutover_pair_lock` and every call of them are removed (they never existed at `c314beb`). The refusal outside READ COMMITTED is written out in the three AFTER statement triggers (the pair lock raised it for an `INSERT` and a `DELETE`); a zero-row statement passes and, outside READ COMMITTED, takes no lock. Cut-over edits wait for each other, date-only moves included (this reverses the goal of H2; the H2 tests now assert that they wait). The row-trigger and statement-trigger recording, the id immutability, the everyone-row and pair-set rules, the commit-time refresh and its `CEM2` locks are unchanged. Remaining limits are in 5.2 item 55 and 11.2. Checks (a) to (d) of the decision are in item 55. |
| Owner decision (2026-11-30): document the V-round findings | The V-round review (findings W1 to W5, below) found no defect that corrupts data. | "Just document whatever is found": the findings are documented, not fixed. No SQL statement, function body, test assertion or runner code changed in this pass; only prose (this document, comments in the draft, `tests/schema/README.md`, comments and `\echo` text in the test files). The viewer repeats none of the false claims and is unchanged. |
| W1 (important, edge cases, bug and performance; minor, security and regression) | The claim "no two cut-over edits can deadlock" and the list of remaining deadlocks (a row lock, `CEM2`) were incomplete: a transaction that holds an earlier lock and then edits a cut-over row can deadlock with another editor, and an edit that waits holds the edit lock while it waits (`40P01`, retryable, no wrong data). The first documentation of this was itself wrong in three ways (X1 to X3 below). | **Documented only, nothing fixed.** Item 55, limits 1 to 10, states the limit once (retry, the rule, examples, safe practice, waiting passed on, `lock_timeout`, cost); the draft comment, 11.1, 11.2 and the V2 row point to it. No new test (the row lock and `CEM2` cases stay the only ones in the suite). An optional code change the reviewer named, not made: `core.merge_customer` taking `CEM4` first closes one case only. |
| W-E2 (minor, edge cases) | Item 43's "a refused statement does not wait for another editor" was false: the statement takes no edit lock but can wait for a row or a unique key and fail `40001`, `23505` or `40P01` instead of `P0001`. | **Documented only.** Item 43, the Locks row of section 12 and item 55 (limit 10). |
| W2 (minor, security) | "New only for child-customer writers and for `FOR UPDATE`" was false (PostgreSQL checks the same privilege for every row-lock strength; link writers at `c314beb` could already hold `FOR UPDATE`); the Locks row of section 12 lacked the revoke sentence the V5 row claimed; the revoke text did not say which roles. | **Documented only.** Item 48, the section 6 grant row, the L3 and V5 rows and both section 12 rows now say "new only for writers of child customers"; both section 12 rows carry the revoke sentence, which applies to the roles whose only need is writing links or children (merge callers, stewards and customer loaders keep theirs). |
| W3 (minor, performance) | Concurrency cost, bulk-delete cost, spreading waits and the tight timing assertion were not stated. | **Documented only.** Item 55 limits 6 and 9, 11.2 (figures are the reviewer's, not reproduced), and the known test limitation below for the 1,500 ms assertion (raising it to 2,500 ms or taking the best of two is the fix, not made). |
| W4 (minor, regression) | `ok_v2_limit2_s1_holds_cem2_exclusive` waits 1 s (the default of `pg_temp.q`) for a full refresh and failed in 4 of 16 parallel runs; two leftover wordings (the draft's "pair-set decisions" note on `CEM4`, the H2 row's "reads no table"); a loaded run measured 38 false cells on `01561b3` against the 37 stated. | **Documented only.** Known test limitation below (the fix would be an explicit long wait); the draft comment and the H2 row corrected; the 38 against 37 was not traced. |
| W5 (minor, regression) | The runner merges psql's stderr into stdout; an interleaved `psql:` fragment glued to an `ok_` header line hides that result set from the count, so a false cell in it would not fail the run. | **Documented only.** Known limitation of the test runner below and in `tests/schema/README.md`; the fix is not made. |
| X1 (important, edge cases) | The text said the commit-time refresh has no lock timeout and recommended a `lock_timeout` on editing sessions. A value set on the session applies inside `COMMIT` too: with `refresh_cutover_windows()` open in one session, a second session that set `lock_timeout = '1s'`, edited and committed got `55P03` from `cutover_refresh_at_commit`, and the edit was lost. | **Documented only.** Items 45, 47, 11.1, 11.2 and item 55, limits 1 and 7: the schema sets none; a session value applies and rolls the transaction back at `COMMIT`; `SET LOCAL` before the edit and `= 0` before `COMMIT` bounds only the edit, or accept the rollback and retry. |
| X2 (important, bug) | 11.2 said transactions that only edit cut-over rows cannot deadlock on the edit lock; two such transactions did get `40P01` from a third transaction's deadlock, and the safe order protects only if every editing transaction follows it. | **Documented only.** Item 55, limits 1, 2 and 5: every edit must be ready to retry; two plain editors cannot deadlock with each other, either can be rolled back by a third; the edit in a transaction of its own. |
| X3 (important, bug) | The rule named the share lock of the foreign key as the conflict; `FOR KEY SHARE` does not conflict with `FOR KEY SHARE`, so a re-parent or a confirmed link held open does not block a cut-over insert for that customer, and several cases that deadlock were not listed (a proposed link, an `identity_allocation`, a customer rename, a `source_system` row, the merge survivor). | **Documented only.** Item 55, limits 3 and 4 state the rule as "any earlier lock, if the editor that holds the edit lock comes to wait for it" and list the cases that were run. |
| X4 (minor, edge cases) | The text did not say what the other session must do for a deadlock to occur, and said the merge rolls back, which depends on timing. | **Documented only.** Item 55, limit 3: which transaction is rolled back depends on whose `deadlock_timeout` fires first. The runner limitation below also names a plain single run that printed 279 for `round8_fixes.sql`. |

**Revision 10 checks.** The first version of revision 10 was re-reviewed (the fourth review, above); the H, L and M fix rounds were each re-reviewed (their findings are the L, M and V rows of the fix round table above); the V fix round (one lock for every cut-over edit) was re-reviewed too (its findings are W1 to W5 in the table above; they were documented, not fixed); the documentation pass that answers W1 to W5 was re-reviewed (its findings are X1 to X4 in the table above; documented, not fixed); the correction that answers X1 to X4 is re-reviewed before the push. The first version's fixes were verified by the scripts in
`tests/schema`: `round7_cutover.sql` (55 result sets with an `ok_*` column, including a randomized check of 180
transactions that the scoped refresh gives what a full recompute gives), `round7_guards.sql` (32) and
`round7_queue.sql` (50), and the earlier scripts, with `round5_cutover.sql` now using a helper, `pg_temp.r5_age_queue()`, that
ages queue rows by switching `rebuild_queue_refuse_update` off for one statement, as the table owner. The runner now keeps psql's row-count footer on: it ends each result set, each row is rebuilt from the header's
field count (so a newline inside a cell cannot close a set early and hide the rows after it), and the rows read must
equal the count psql reports. Proof: a temporary script with a cell holding a newline ahead of a failing row passed the old runner
and fails the new one. `tests/schema/run_all.sh` builds a fresh database from the schema file for each of
eighteen scripts and ran them against PostgreSQL 17 on 2026-11-29 and printed ALL PASSED: 18 scripts and 684 result sets with an
`ok_*` column. The `dblink` extension is needed by eight of them (`round5_misc`, `round5_paths`, `round5_queue`, `round6_cutover`, `round6_guards`,
`round6_queue`, `round7_cutover`, `round7_guards`; `grep -l dblink` lists them).

The fix round's own checks are in the new `round8_fixes.sql` (280 result sets with an `ok_*` column after the V round, three to five minutes of run time at most (a reviewer's full suite took 2 min 08 s), needing `dblink` and a server whose `max_locks_per_transaction` is 64 or less). Each G1 to G9 test was run first on the first
version of revision 10, where it fails (41 `ok_*` cells false on the first version, and errors for objects that did not exist), and then on
this file, where every cell is true. The H and L rounds added their tests to the same file: the L1, L2 and L4c assertions were run first on the H-round schema, where 14 `ok_*` cells are false (the re-point does not wait, takes no lock and is not refused outside READ COMMITTED; the date-only refusals return no error), and then on this one, where every cell is true. The M-round assertions (M1, M2, M3 and M5) were run first on the schema before the M round, where 23 `ok_*` cells are false or NULL (the id and the note changes are accepted, a ticket re-point pair deadlocks with `40P01`), and then on this one, where every cell is true; the M2 races fail 30 cells with the old-pair branch removed and 35 with the lock call removed. The V round then changed the tests it had to (the lock sets are now the one lock, the H2 date-move assertions are inverted, four vacuous M1 assertions were dropped; the section 13.1 rows say which) and added the V1 to V4 sections. The V assertions were run first on the M-round schema (`01561b3`): the whole of `round8_fixes.sql` gives 37 false cells there (the inverted waits and the lock sets, the day that completed or was backfilled during the wait, the re-point against a multi-row delete in one order of the pairs, the two remaining deadlocks, the timing of a 10,000-row date move after small updates, the leftover mention of the pair functions) and an error for the missing lock function. Mutations of this file, run on the V part of the script: the lock trigger moved to AFTER fails 11 cells, removed 24, each of the three recorded-marker terms dropped 1, the nested-loop join 2, the refusal removed from the insert trigger 5 and from the delete trigger 5. The suite then printed ALL PASSED: 19 scripts and 964 result sets with an `ok_*` column (684 and 18
before the fourth review, 883 and 19 before the V round, with 199 in `round8_fixes.sql` instead of 280; `round7_cutover.sql` and `round7_guards.sql` changed one assertion each, for the lock set of a scoped refresh, which now includes the touched
customer's own key, and for the link guard, which now takes no advisory lock; `round6_cutover.sql` and `round7_queue.sql` changed for G11). The randomized
180-transaction equivalence check of `round7_cutover.sql` still passes and `core.v_cutover_window_drift` is empty at the end of it. Nine scripts need `dblink`
(`round8_fixes` is the ninth). Measured figures are in 5.2 item 37
and 11.2. Not verified: any timing at production volumes beyond the fixtures there; the 12-way concurrent failure of the
reviewers, which the lighter harness did not reproduce; the rollup job, which does not exist yet; and the lint in 13.3,
which was not re-run for this revision.

**Known limitations of the test runner and of the tests (documented, not fixed: W3, W4, W5).**

- **The runner can leave a result set uncounted (W5).** `tests/schema/run_all.sh` merges psql's standard error into its
  standard output (`2>&1`). An interleaved `psql:` fragment can be glued to the header line of a result set (seen once in 8
  runs of `round7_guards.sql`: `psql:ok_reparent_refused_after_the_mark`); the header is then not recognised and the whole
  set is silently not counted, so a false cell in it would not fail the run. Seen: totals of 963 instead of 964 twice and
  278 instead of 280 for `round8_fixes.sql` in one run, and on a plain single run 279 for `round8_fixes.sql` and 31 for `round7_guards.sql`. So `ALL PASSED` does not prove that every result set was counted,
  and the printed counts can differ from the stated ones. The fix would be to keep stderr in a separate file, scan both
  files, and assert an expected set count per script; it is not made.
- **A timing assertion with little headroom (W3).** `ok_v4_a_10000_row_date_move_after_twenty_small_updates_takes_under_1500_ms`
  is a wall-clock limit; the reviewer measured 325 to 395 ms for it on an idle server and put the headroom on a busy server
  at about 1.3 times, so it can fail on a loaded machine. Re-run it alone; the fix would be a limit of 2,500 ms or the best of two runs.
- **A load-dependent assertion (W4).** `ok_v2_limit2_s1_holds_cem2_exclusive` runs a full refresh through `pg_temp.q()`, whose
  default wait is 1 s; it failed in 4 of 16 parallel runs. The fix would be an explicit long wait. A loaded run also
  measured 38 false cells at `01561b3` where 37 are stated above; the difference was not traced.
- **The deadlock cases that are not tested (W1).** Only the row lock and `CEM2` cases are in the suite (5.2, item 55, limit 4).

**Revision 9 checks.** Revision 9 was re-reviewed afterwards (the third pre-push review, above), which found defects in it. Its fixes were verified by the scripts in `tests/schema` and by
measuring each finding on revision 8 and again on revision 9. `tests/schema/run_all.sh` builds a fresh database from
the schema file for each script, pinned to UTC and ISO, MDY, and ran fifteen scripts at revision 9 (eighteen now, above): `smoke3`, `smoke4`,
`feed_test`, `round3_regression`, `round4_regression`, `round5_cutover`, `round5_deals`, `round5_guards`,
`round5_misc`, `round5_paths`, `round5_queue`, `round6_cutover`, `round6_feeds`, `round6_guards` and
`round6_queue` (each a `.sql` file). The `dblink` extension is needed by `round5_misc`, `round5_paths`,
`round5_queue` and the round 6 scripts that use two sessions. A script passes only when all of these hold: psql
exits with status 0; the output has no `ERROR:` or `FATAL:` line, no psql message (an invalid command, an
unterminated string, no rows for a variable, a lost connection) and no `NOTICE:  FAIL` line; the last line is
`END_OF_SCRIPT`; every result set with an `ok_*` column has at least one row and every `ok_*` cell is true (false
and NULL both fail); and at least one such result set exists. Every refusal assertion was shown to turn false when
the error helper is disabled, and the suite fails when any of three guards is removed. On 2026-11-29 the suite ran against PostgreSQL 17 and printed ALL PASSED: 15 scripts and 547 result sets with an `ok_*` column.

Measured on data generated for these runs, before the fixes of revision 9 and after:

| Cut-over refresh, at 4,000 / 8,000 cut-over rows | Before | After |
|---|---|---|
| A second session confirms a link while another transaction holds a confirmed link | 3.0 s (the lock timeout) | under 1 ms |
| `merge_customer` | 751 ms / 1,356 ms | 231 ms / 400 ms |
| One confirmed-link insert and commit | 240 to 257 ms / 422 to 437 ms | 212 to 216 ms / 371 to 395 ms |
| Nightly refresh with nothing changed | about 250 ms / 452 ms | about 225 ms / 397 ms |
| One day of `core.v_alert_effective` | 239 ms / 308 to 324 ms | 228 to 338 ms / 238 to 240 ms |
| One identity of `core.v_ticket_effective` | | 4 to 6 ms |

In revision 9 a commit that changed coverage still recomputed the whole window set; the third review measured that
at 0.4 to 0.7 s for one link (the 0.2 to 0.4 s stated here was wrong), and revision 10 scopes it (above). With
stale statistics on the window table one query took 11 s instead of 0.2 s, which is why 11.1 lists an `ANALYZE`
after bulk cut-over changes.

| Write path (queue triggers) | Before | After |
|---|---|---|
| 1,000,000 past-dated ticket inserts | 35 to 40 s | 28 s |
| 1,000,000 alert inserts | 14 to 16 s | 17 s |
| 100,000 status updates in one statement | 2.9 s | 2.5 s |
| 100,000 status updates in 1,000 transactions | 3.3 s | 3.5 s |

Not verified: any timing at production volumes beyond these; the rollup job itself, which does not exist yet; and the
lint in 13.3, which was not re-run for this revision.

**Not done:** the third review ran on revision 4. Its fixes (revision 6), the feed registry (revision 5) and
the scale fixes and owner changes of revision 7 have not themselves been reviewed cold, apart from what the pre-push
reviews read. The pre-push fixes of revision 8 were reviewed once, by the second pre-push review, which found
defects in them. The fixes of revision 9 were reviewed once, by the third pre-push review, which also found defects in
them (revision 9 had already reached GitHub at `c314beb` when its fixes were made). The fixes of revision 10 have not been reviewed cold; they will be
before they are pushed. Revisions 5, 6 and 7 were verified only by the tests below, which I wrote. The earlier rounds
each found real defects in fixes that my own tests had passed. Revisions 8, 9 and 10 were verified by the scripts in
`tests/schema` (see their checks above and below).

**Revision 4 checks.** Applied to a fresh PostgreSQL 17 database and the revision 3 test script re-run with
the same results. In addition: a deal with 1 on the bundle and 100 on the lines is listed for review and
counted at 100; a deal with 100 and 20 leaves the list once a steward records "both added" and counts 120;
the old "larger" decision is refused; an insert or update from a session set to America/New_York is
refused while reads work and return the UTC day; every table carries the UTC guard. The timings in 13.2
were not re-measured; the only query change is the review condition.

**Revision 5 checks.** Applied to a fresh PostgreSQL 17 database with no errors; the database then held 58
tables and 30 views, and every table carried the UTC guard. A load run or cursor for an unregistered feed
is refused by the composite foreign key. Ten feeds were loaded with test runs. Each of the eight health
states (retired, paused, stuck, never loaded, late, failing, degraded, healthy) came back for the feed
built for it, with a reason; degraded was reached three ways (reject ratio, an open rejected row, and zero
rows on a feed marked suspect). `landing.v_late_feed` listed exactly four feeds, in the order stuck,
failing, never loaded, late. `landing.v_feed_run_daily` split runs at 23:30 and 00:30 UTC onto separate
days, left out a run 100 days old, and gave the right totals and run seconds. An insert or update on
`landing.feed` from a session set to America/New_York is refused. The earlier regression script was re-run
on a fresh database and gave the same results apart from timestamps and one generated ID; it needs no feed
rows because it never loads a batch. Not measured: speed of the health view at production volumes. It reads
tens of feeds through the two `load_batch` indexes, but I did not time it on a large `load_batch`.

**Revision 6 checks.** Applied to a fresh PostgreSQL 17 database with no errors; it held 58 tables and 32
views (counted in the database). The script `round3_regression.sql` has one test per item on a shared
fixture, each in its own rolled-back transaction, and every result column came back true. The expected
errors appeared where intended: a `fixed` override without a number or a number without `fixed`, link
delete and re-dating, hiding a cost, TRUNCATE of the three tables, and writes from America/New_York,
Europe/London and a non-ISO date style. GMT, Etc/GMT, GMT0, +00 and UTC0 sessions were accepted. A new
partition carried the guard, and the guard view reported a partition whose guard I dropped. The three
earlier regression scripts were re-run and compared with revision 5 output run the same way. Differences:
the number of queue rows rose (all_sold 2 to 3, customer 12 to 14, identity 7 to 8 and 7 to 10) because
more changes now queue; the override table's failing-row text has the new column; context line numbers in
the guard function moved. Nothing else changed. The old smoke script's two updates of a column that does
not exist on `core.customer` still fail, as before. Lint gave only the two known errors (`fin.audit_log`,
`core.measure_daily`). Speed, with 5,000 customers, 100,000 deals, 500,000 sold lines and 1,000,000
tickets (about 5% in chains) at 4 MB work memory, on data I generated for this run, the revision 5 schema
and revision 6 timed on the same data: sold quantity on a date 1.1 s before, 1.9 to 2.1 s now; deal review
list 1.8 s before, 3.8 to 4.2 s now (13.7 s with my first version, which scanned the deal view five times;
now one scan); effective tickets 1.0 s before, 1.0 s now (that was a `count(*)` that skipped the chain join; see the revision 7 checks for the full view); contract status 0.25 s before, 0.25 to 0.28 s
now; one lookup by ID 15 ms before, 13 ms now. Against the figures in 13.2 (0.6 s, 3.3 s, 1.0 s, 0.7 s,
9 ms) the sold quantity query is 3.3 times slower; I tried two rewrites and kept the simpler one. The time
goes to joining 500,000 lines to the SKU chain and offering and spilling at 4 MB. Not verified: any
timing at production volumes beyond these; the rebuild job itself, which does not exist yet; the 'fixed'
mode with unconvertible units beyond the logic reading.

**Revision 7 checks.** Applied to a fresh PostgreSQL 17 database with no errors. The database then held 4
schemas, 60 tables (5 partitioned, with 20 yearly partitions), 45 views and 27 functions, counted in the
database, and every table and partition carried the UTC guard. The script `round4_regression.sql` has one item
for each change on a shared fixture (14 items covering S1 to S7, Q2 to Q5, X1 and X2), each in its own
rolled-back transaction. All 182 result columns came back true, and the expected errors appeared where
intended. Among the things shown: a non-UTC write straight into a partition is refused; a hole in the
partitions shows in the horizon view; the hub case joins no group; a three-hop chain and a re-linked chain keep
the right root and depth; 22 tickets in one chain are refused; ten migrated tickets queue one row; an allocation
of 60 and 40 splits the daily rows 6 and 4 and the totals equal the unallocated totals; shares above 1 are
refused; 1 against 100 counts 100 either way, -1 against -100 counts -100, 1 against 1 counts 1 and 100
against 20 is flagged; add-ons extend a contract's term; a family with two contracts in different states takes
the worst; two customers of one system pair cut over on different dates while a third with no row stays on the
legacy system and a pair with no rows is unchanged; legacy records after cut-over are listed and not counted,
for tickets, alerts and findings; a proposed link can be re-dated, a confirmed one cannot; an alert linked to
a legacy ticket reports its successor. The earlier scripts were re-run on fresh databases and compared with
the revision 6 output. `round3_regression.sql` came back identical except for the helper's new name and the
new text of the link-start error. `smoke3.sql` and `smoke4.sql` differ only where a decided change alters the
result: yearly partition names in two error lines; the horizon view's columns and values (3 years ahead, not
6 months); the helper's name and the error context; a bundle line of 1 beside offering lines of 100 is no
longer flagged (one column went from true to false and that deal left the review list); and the rebuild
queue holds 1 ticket-day row where it held 3 (the new coalescing). `feed_test.sql` is identical apart from times. Lint gave only the two
known errors (`fin.audit_log`, `core.measure_daily`) and one more false-positive warning (`core.source_cutover`
leads its unique key with the legacy system, which the linter does not read).

Speed, on data I generated for this run, at the default 4 MB work memory, loaded with every trigger on: 5,000
customers, 50,000 identities (20,000 Salesforce accounts, 27,000 ticketing organizations and 3,000 tenants that
point at one account), 100,000 deals, 500,000 sold lines and 2,000,000 tickets. Of the tickets, 190,000 are in
migration chains (90,000 chains, 10,000 of them three hops), 100,000 have a parent, 9,478 are deleted and 6,309
are in audit mode. 200 families are offboarded. Each query ran several times; the ranges are the spread.

| Query | Revision 7 | Target |
|---|---|---|
| `core.sold_quantity_as_of(current_date)` | 0.75 to 0.85 s (1.7 to 2.0 s before its rewrite, same data) | near 1 s |
| `core.v_deal_review` | 3.4 to 3.7 s (3.7 to 4.1 s before) | none |
| Full `core.v_ticket_effective`, with `sum(chain_time_worked_seconds)` and the other chain columns | 2.0 to 2.1 s | under 2 s: missed by a small margin |
| `core.v_ticket_effective` for one identity, `LIMIT 50` | 2 to 3 ms | under 50 ms |
| `core.v_family_contract_status` | 2.7 to 2.8 s | none |
| `core.v_offboarding_gap` (200 families) | 0.17 to 0.21 s | none |
| `core.v_link_suggestion` over 50,000 identities | 0.75 to 0.82 s | none |
| Discovery, hub case: `core.v_identity_hub`, `core.v_identity_component` | 0.32 s, 0.5 s | well under 1 s |
| `core.lookup_by_any_id` | 21 to 22 ms | none |

The full ticket view just misses its target. In `EXPLAIN ANALYZE` it is two branches. The first, the 1.8 million
tickets with no earlier hop, spends about 1.3 s: a parallel scan, the two joins to the cut-over windows (empty
here), a hash anti join against the live later hops, the join to `norm_status`, and wide rows passed through
Gather. The second, the 89,000 later hops, spends about 0.85 s, mostly in the nested loop that reads each
chain for its totals. The planner underestimates how many tickets are live, because the cut-over date test has
only a default selectivity, so it hashes the big side of the anti join. I did not find a change that stays
correct and is cheaper. With a cut-over row for everyone the full view took 1.1 to 1.2 s (fewer tickets count)
and one identity 2 to 3 ms. With 401 rows, one per family, the full view took 1.8 s and one identity 0.13 s;
the windows themselves took 2 ms and 71 ms. The sold-quantity rewrite computes the line breakdown only for the
lines in force on the day, and its output matched the old query row for row on the two days I compared. Not
verified: any timing at production volumes beyond these, with more than 401 cut-over rows, or on the
`landing.source_record` and `core.measure_daily` tables, which this data does not fill; the rollup jobs
themselves, which do not exist yet; the hub case from the reviewer's own script, which I did not have (I built
an equivalent); and the allocated daily views at volume.

**Revision 8 checks.** Revision 8 was re-reviewed afterwards (the second pre-push review, below). Its fixes were verified in two ways: by the
scripts in `tests/schema`, and by reproducing each finding on revision 7 and again on revision 8.
`tests/schema/run_all.sh` builds a fresh database from the schema file for each script and runs `smoke3.sql`,
`smoke4.sql`, `feed_test.sql`, `round3_regression.sql`, `round4_regression.sql` and six `round5_*.sql` scripts
(`round5_cutover`, `round5_deals`, `round5_guards`, `round5_misc`, `round5_paths` and `round5_queue`) that cover the
fixes of this revision. A script passes when no `ok_*` result is false, no `ERROR:` line appears and no `NOTICE:  FAIL`
line appears. Every expected refusal is asserted (70 sites were converted), and no script depends on the
calendar year. The builder removed three guards in turn and the suite failed each time, which shows the
assertions can fail. At 800 cut-over rows the results were identical to revision 7.

Speed, on data generated for this run: 2,000,000 tickets, 1,000,000 alerts and 4,000 per-family cut-over rows.
Before the fix, one day of alerts took 8.4 s at 800 cut-over rows, and a one-customer query did not finish in
100 s at 4,000 rows.

| Query | Revision 8 | Target |
|---|---|---|
| `core.v_ticket_effective` for one identity, `LIMIT 50` | 3 to 11 ms | under 50 ms |
| Full `core.v_ticket_effective` | 1.96 to 2.64 s | under 2 s: missed at the top of the range |
| One day of `core.v_alert_effective`, with the effective ticket | 24 to 45 ms | none |
| `core.refresh_cutover_windows()` with nothing changed | 0.6 s | none |
| `core.refresh_cutover_windows()`, full rebuild | 1.3 s | none |

Write-path cost of the queue triggers, revision 7 to revision 8: past-dated ticket inserts 26 s to 34 s per
million (1.29 times), alert inserts 14.1 s to 14.6 s per million, and 100,000 status updates in one statement
3.9 s to 3.0 s. JIT added 3 to 4 s to one-customer queries on these views, which is why 11.1 turns it off. Not
verified: any timing at production volumes beyond these; the rollup job itself, which does not exist yet; and
the lint in 13.3, which was not re-run.

### 13.2 Record of the revision 3 checks

**Executed, not only linted.** Revision 3 was applied to a fresh database on a throwaway PostgreSQL 17
container and ran clean. A test script then confirmed:

- **Normalization:** deal-stage and identity-status mappings are accepted; a source-system successor loop
  is refused.
- **Hierarchy:** the parent in effect follows the Salesforce parent, switches to a steward override and
  back; a loop is refused; a merged customer cannot be a parent.
- **Discovery:** with "ServiceNow shares Salesforce IDs" declared, a health record referencing the
  Salesforce account, and the Salesforce account referencing an alert tenant, all four are proposed for the
  one customer. A separate pair with no customer is proposed as a new customer.
- **Links:** repointing a link is refused; a second customer for the same identity at the same time is
  refused.
- **Lookup:** a 15-character Salesforce ID returns the customer and all four of its identities. So does an
  ID whose link was ended, and so does an ended ID that belonged to a merged-away duplicate.
- **Merge:** a direct merge is refused; merging a parent into its own child works and lifts the child.
- **Deals:** bundle alone, bundle and lines both 100, and bundle 1 with lines 100 each count 100. Bundle
  100 with a line of 20 counts 100 and is flagged; after a steward sets it to "sum", it counts 120 and
  leaves the list. A negative amendment and an add-on on a replaced SKU both apply from their start date
  (420 in March, 430 in August). A lost deal and an expired deal count nothing. Unmapped quantity shows as
  its own line.
- **Contract status:** in term; then, with the end date passed, out of compliance while the renewal is
  open and offboard due once it is closed lost.
- **Tickets:** a three-system migration chain appears once with the January open time and the summed
  effort. An audit-mode ticket is listed separately while the legacy ticket counts; clearing the flag
  swaps them. A deleted ticket is gone. A newly added open status is treated as open. A child of a legacy
  parent points at the successor. Parent and migration loops are refused.
- **Offboarding:** an offboarded customer lists five live identities, including one whose link was ended
  and one inherited from a merged duplicate, plus open tickets and an active child.
- **Alerts:** rows land in the right partitions; a row for a period with no partition is refused; an evaluation
  step cannot "succeed" and an enrichment step cannot "match"; the horizon view reports how far ahead partitions exist.
- **Money:** a double submit and a missing submission ID are refused; a correction supersedes; an edit is
  refused.
- **Overage:** judged on the family row (40 over); a unit with nothing sold claims none.
- **Change tracking:** "seen again" on an identity does not move `updated_at`.

These checks describe revision 3 and are kept as a record. The current checks, which can be run again, are the
scripts in `tests/schema` (see the revision 9 checks in 13.1).

**Timings** (revision 3; re-measured in the revision 6 and revision 7 checks above) with 5,000 customers, 100,000 deals, 500,000 sold lines and 1,050,000 tickets, at Azure's
default 4 MB work memory: sold quantity on a date 0.6 s; deal review list 3.3 s; effective tickets 1.0 s
(a `count(*)` that skipped the chain join; the full view is 2.0 to 2.1 s in revision 7);
contract status for all families 0.7 s; lookup by ID 9 ms.

### 13.3 Lint (`ddl_lint.py`)

| Finding | Resolution |
|---|---|
| ERROR: no primary key on `fin.audit_log` | False positive. The key is added by `ALTER TABLE` on the next line |
| ERROR: no primary key on `core.measure_daily` | Justified. It has a `UNIQUE NULLS NOT DISTINCT` key, because `offering_id` is legitimately empty for a customer-wide measure |
| WARN: foreign key not indexed — `sku_offering_map.sku_id`, `labor_rate.team_id`, `measure_daily.source_identity_id` | False positives. Each leads an exclusion or unique index the linter does not read |
| WARN: foreign key not indexed — `alert_step.automation_job_id`, `alert_step.automation_rule_id` | Deliberate. See the note under section 10 |
| WARN: foreign key not indexed — references to `norm_*`, `unit`, `source_system`, `offering`, `risk_model` | Justified. Small reference tables whose rows are never deleted |
| WARN: foreign key not indexed — `source_cutover.legacy_source_system_id` | False positive. It leads the unique key, which the linter does not read |
| INFO: identity column on partitioned table needs PG17+ | Accepted; minimum version is 17 |
| INFO: no `created_at` | Accepted. Sourced rows carry `first_seen_at`, `source_updated_at` or `loaded_at` |

### 13.4 Migration b0002: review fixes (2026-12-18)

Five fixes from the architecture review, in one migration (`migrations/sql/0002_review_fixes.sql`, plus the companion `migrations/sql/0002_review_fixes_key_format.sql` that runs first). The owner lifted the hold on table changes for them; no feature table and no landing-to-core mapping came with them. Forward-fix only. The migration runs in two transactions (`key_format` on `core.source_system` first and committed, then the rest) so that an `ACCESS EXCLUSIVE` lock on `core.source_system` is never held together with a lock on `landing.ingest_job`; drain the ingest workers for the whole run.

| # | Decision | Why |
|---|---|---|
| 1 | `summary.claim_rebuild(p_scopes text[])` claims only the named scopes, oldest first, with `FOR UPDATE SKIP LOCKED`; an unknown or NULL scope raises, an empty list claims nothing. `claim_rebuild()` is unchanged | The zero-argument claim marks every unprocessed row, so two rollup workers (or a worker that handles only the ticket scopes) cannot share the queue. The scope list is a copy of `rebuild_queue_scope_check`; a test compares the two |
| 2 | `core.audit_row()` reads a literal `--omit` argument: the arguments before it are the key columns, those after it are left out of before/after. The three `core.assignee` triggers omit `email`, `display_name` and `username` | Audit rows copied staff e-mail, names and user names (often `first.last`) into an append-only log. A misspelled omit name is ignored by jsonb, and the function must not fail an audit write, so a test checks every omit name of every trigger against its table. Existing audit rows are not rewritten (known leftover). No other trigger changes |
| 3 | `landing.ingest_job_refuse_attempt_edit` refuses a change to `attempts` or `last_error` when the old row is `succeeded`, `failed` or `cancelled` | A finished job is history. No code writes either column on a finished row (checked in `jobs.py`, `store.py` and the baseline's own writers); the shadow purge stamps other columns, which stay open |
| 4 | `landing.v_feed_run_daily.stopped`, the last column | `runs` counted stopped batches that were in neither `succeeded` nor `failed`. The view is not modelled in `cube/` |
| 5 | `core.source_system.key_format` (`'plain'` or `'sf_id'`, default `'plain'`); `core.lookup_by_any_id` tests it instead of `code = 'salesforce'`. The row coded `salesforce` is set to `sf_id` by the migration | CEM is a framework: matching must not name one vendor. `key_format` is a property of the system, whatever its code: a system registered later (Salesforce is only the example) states `key_format = 'sf_id'` itself, or its ids match as `plain`. The registration snippet in `docs/ingestion-dlt.md` and the README do so |

### 13.5 Lookup tables and the example seed pack (2026-12-18)

The owner decided that CEM is a framework: no installation-specific mappings in the core. Installation-flavoured lists
that were `CHECK (col IN (...))` or seed rows moved out of the baseline. The baseline was edited in place (no hub was
deployed), so this is not a migration. Every CHECK list and every seed row was classified: a value that code branches
on (SQL or Python), or that defines CEM's own semantics, stays a `CHECK`; a list an adopter would extend becomes a lookup
table; a seed row that describes one organisation leaves the baseline.

| # | Decision | Why |
|---|---|---|
| 1 | `core.source_system.domain` is a foreign key to the new lookup `core.source_domain (code, name)`; the CHECK list is gone. The baseline seeds the eight kinds (crm, ticketing, alerting, health, telemetry, marketing, finance, cem): the families of data CEM models | An adopter has other kinds of system (billing, hr, ...) and adds a row instead of altering a constraint. No SQL or Python branches on a domain value |
| 2 | `core.team.function` is a foreign key to the new lookup `core.team_function (code, name)`; the CHECK list and the default `'support'` are gone. The default is `'other'`, the one seeded row | The functions of a team (soc, customer success, ...) are the organisation's. Only a neutral row is universal |
| 3 | Seeded units shrink to `each`; `core.offering.default_unit_code` defaults to `'each'` (was `'endpoint'`) and the two conversions to `endpoint` are gone from the baseline | Endpoint, workstation, server and identity are the units of one business, and the conversions are its own, not physics |
| 4 | `fin.cost_category` is empty in the baseline | Analyst, CSM and operations labor, licenses and hosting are one organisation's categories |
| 5 | The new lookup tables follow the other curated tables: `utc_guard`, an audit trigger (`core.audit_row('code')`, so an adopter's edits are recorded), foreign keys without cascade (a code in use cannot be deleted or renamed). The referencing columns are not indexed (tiny tables whose rows no code deletes), stated in the lint suppressions | Database-architect rule: every foreign key is indexed or has a stated reason |
| 6 | The example seed pack is `seeds/example/*.sql` (team functions, units and conversions, cost categories), idempotent (`ON CONFLICT DO NOTHING`), applied by `cem db seed example` in one transaction under the audit actor `cli/<person>`; `--print` writes the SQL and connects nowhere. The schema tests (`tests/schema/run_all.sh`) load it into the databases of the scripts whose first line is `-- needs: example-seeds` | An example to edit in a source checkout (the command reads only that directory) or copy and apply with psql, not something the schema needs, except that entering costs needs one `fin.cost_category` row. The image carries it (`.dockerignore`) |

Kept as `CHECK` on purpose: everything the code or a view branches on (`alert.disposition`, `step_kind` and `outcome`,
`deal.deal_type` expansion and amendment, `customer.lifecycle_status`, `source_identity.entity_kind` where `lead` is
excluded from name matching, the cut-over `entity`, `code_map` kinds, the job, batch and parity vocabularies, rebuild
scopes), and the sets that define CEM's own model: `assignee.kind`, `automation_rule` kinds and scope, `rollup`,
`sla_policy.metric`, `amount_basis`, `allocation_method`, `key_format`, `source_system.lifecycle`, `journey_event_type.stage`. Left as
`CHECK` for the owner to decide (no code branches on them, but they may be the framework's own): `ticket.origin`,
`measure_definition.measure_kind`, `fin.cost_category.cost_class`, `customer_risk_daily.band`, and the seeded `norm_class`
value `security_alert`.

## 14. Later plans (not this build)

- Loaders per source, including which fields are stripped and which references feed `identity_xref`. The
  load order is Salesforce first, then ServiceNow together with the old automation platform (decided by the
  owner).
- The jobs that fill `summary`, drain `rebuild_queue`, re-derive normalized codes, and evaluate service
  targets.
- The `pg_cron` schedule for the jobs in section 11.1: partition creation, the nightly statistics and window refresh, and the daily queue purge.
- The cost-entry form and the steward screens for links, discovery suggestions, SKU and product mappings,
  and deal decisions.
- A calendar table for BI tools, if the chosen tool wants one.
- The margin layer: monthly cost allocation and margin by customer, offering and family, in `fin`.
- The churn scoring method. The owner will define it later; the risk tables stay as placeholders.
- Marketing and lead sources.
